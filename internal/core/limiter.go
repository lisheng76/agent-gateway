package core

import (
	"context"
	"sync"
)

// limiter 是可动态调整容量的并发闸门。
//
// 为什么不用固定大小的 channel：channel 容量不可变，运行时改 max_concurrent 只能换一个，
// 那样正在排队的人就丢了等待。这里用「等待队列 + close 信号」，调大上限时立刻放行排队者。
//
// 取消安全性：ctx 先结束时，会把等待者从队列摘掉；如果此时已经被放行（不在队列里了），
// 就把占用的名额还回去，避免名额泄漏。
type limiter struct {
	mu       sync.Mutex
	limit    int
	inFlight int
	waiters  []chan struct{}
}

func newLimiter(n int) *limiter {
	if n <= 0 {
		n = 1
	}
	return &limiter{limit: n}
}

// acquire 获取一个名额，阻塞直到有空位或 ctx 取消。
func (l *limiter) acquire(ctx context.Context) error {
	l.mu.Lock()
	if l.inFlight < l.limit {
		l.inFlight++
		l.mu.Unlock()
		return nil
	}
	ch := make(chan struct{})
	l.waiters = append(l.waiters, ch)
	l.mu.Unlock()

	select {
	case <-ch:
		return nil
	case <-ctx.Done():
		l.mu.Lock()
		defer l.mu.Unlock()
		for i, w := range l.waiters {
			if w == ch {
				l.waiters = append(l.waiters[:i], l.waiters[i+1:]...)
				return ctx.Err() // 还没轮到我们，直接走人
			}
		}
		// 已经被放行（wakeLocked 里 close 了 ch），但 ctx 也取消了：把名额还回去
		l.inFlight--
		l.wakeLocked()
		return ctx.Err()
	}
}

func (l *limiter) release() {
	l.mu.Lock()
	l.inFlight--
	l.wakeLocked()
	l.mu.Unlock()
}

// SetLimit 调整上限：调大时立刻放行排队的等待者。
func (l *limiter) SetLimit(n int) {
	if n <= 0 {
		return
	}
	l.mu.Lock()
	l.limit = n
	l.wakeLocked()
	l.mu.Unlock()
}

func (l *limiter) cap() int {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.limit
}

func (l *limiter) stats() (inFlight, limit, waiting int) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.inFlight, l.limit, len(l.waiters)
}

func (l *limiter) wakeLocked() {
	for l.inFlight < l.limit && len(l.waiters) > 0 {
		ch := l.waiters[0]
		l.waiters = l.waiters[1:]
		l.inFlight++
		close(ch) // 唤醒
	}
}
