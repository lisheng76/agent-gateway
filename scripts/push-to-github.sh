#!/usr/bin/env bash
# 一键把仓库推到 GitHub：创建远程仓库（若不存在）-> 设置 origin -> 推送 -> 写 description/topics
#
# 用法：
#   GH_TOKEN=ghp_xxx ./scripts/push-to-github.sh [repo_name]
#
# 安全约定：
#   - token 只通过环境变量传入，不写进任何文件，也不写进 .git/config
#   - 推送用一次性 URL（x-access-token:...），推完把 origin 复位成干净的 https 地址
set -euo pipefail

REPO="${1:-agent-gateway}"
: "${GH_TOKEN:?请先设置 GH_TOKEN 环境变量}"

api() { curl -sS -H "Authorization: Bearer ${GH_TOKEN}" -H "Accept: application/vnd.github+json" \
        -H "X-GitHub-Api-Version: 2022-11-28" "$@"; }

echo "==> 1/5 校验 token 与身份"
ME="$(api https://api.github.com/user)"
OWNER="$(printf '%s' "$ME" | python3 -c 'import sys,json; d=json.load(sys.stdin); print(d.get("login",""))')"
if [ -z "$OWNER" ]; then
  echo "token 无效或权限不足：$(printf '%s' "$ME" | head -c 300)"; exit 1
fi
echo "    已认证为: ${OWNER}"

echo "==> 2/5 检查仓库是否已存在"
CODE="$(curl -sS -o /dev/null -w '%{http_code}' -H "Authorization: Bearer ${GH_TOKEN}" \
        "https://api.github.com/repos/${OWNER}/${REPO}")"
if [ "$CODE" = "200" ]; then
  echo "    仓库 ${OWNER}/${REPO} 已存在，直接推送"
else
  echo "    创建仓库 ${OWNER}/${REPO} (public)"
  OUT="$(api -X POST https://api.github.com/user/repos -d "$(python3 - <<PY
import json
print(json.dumps({
  "name": "${REPO}",
  "description": "把智能体 CLI（claude/codex/gemini/aider…）包装成 HTTP + SSE 服务的网关：任务队列、流式事件、超时取消、沙箱与内置 Web 控制台",
  "private": False,
  "has_issues": True,
  "has_wiki": False,
  "auto_init": False,
}))
PY
)")"
  printf '%s' "$OUT" | python3 -c 'import sys,json; d=json.load(sys.stdin); print("    ->", d.get("html_url") or d.get("message"))'
fi

echo "==> 3/5 设置 topics"
api -X PUT "https://api.github.com/repos/${OWNER}/${REPO}/topics" \
  -d '{"names":["ai-agents","cli","gateway","golang","sse","llmops","devtools","claude-code"]}' >/dev/null || true

echo "==> 4/5 推送代码"
git remote remove origin 2>/dev/null || true
git remote add origin "https://github.com/${OWNER}/${REPO}.git"
git -c credential.helper= push "https://x-access-token:${GH_TOKEN}@github.com/${OWNER}/${REPO}.git" HEAD:main --force-with-lease 2>&1 | tail -5
# 复位成干净的 remote，避免 token 落在 .git/config 里
git remote set-url origin "https://github.com/${OWNER}/${REPO}.git"

echo "==> 5/5 完成"
echo "    仓库地址: https://github.com/${OWNER}/${REPO}"
git log --oneline -1
git ls-remote --heads origin 2>/dev/null | head -3 || echo "    （远端校验需要凭据，可忽略）"
