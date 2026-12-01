# Shared settings for the CI51 demo scripts (sourced, not run directly).
REPO="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
export JAVA_HOME=/opt/homebrew/opt/openjdk@17/libexec/openjdk.jdk/Contents/Home
export PATH="$JAVA_HOME/bin:/opt/homebrew/opt/kafka/bin:/opt/homebrew/opt/postgresql@16/bin:/opt/homebrew/bin:$PATH"
BS=localhost:9092

B=$'\033[1m'; C=$'\033[36m'; G=$'\033[32m'; Y=$'\033[33m'; R=$'\033[31m'; N=$'\033[0m'
say()    { echo "${C}==>${N} ${B}$*${N}"; }
ok()     { echo "  ${G}✓${N} $*"; }
warn()   { echo "  ${Y}!${N} $*"; }
fail()   { echo "  ${R}✗ $*${N}"; }
banner() { clear; echo; echo "${B}${C}══════════════════════════════════════════════════════════════════════${N}";
           echo "${B}   $*${N}"; echo "${B}${C}══════════════════════════════════════════════════════════════════════${N}"; echo; }
pause()  { echo; read -r -p "${Y}▶ Press Enter to $1...${N} " _; }
run()    { echo "${B}\$ $*${N}"; "$@"; }

find_venv() {
  for v in "$REPO/.venv" "$HOME/Downloads/bda/.venv" "$HOME/Downloads/bda/venv" "$REPO/venv"; do
    [ -f "$v/bin/activate" ] && { echo "$v"; return 0; }
  done
  return 1
}
activate_venv() {
  local v; v=$(find_venv) || return 1
  # shellcheck disable=SC1091
  source "$v/bin/activate"
  export PYTHONPATH=$(python -c "import site; print(site.getsitepackages()[0])")   # PyFlink (PEMJA) needs this
}
beeline() { docker exec -i hive4 beeline -u jdbc:hive2://localhost:10000/ --silent=true --showHeader=true "$@" 2>&1 | grep -v -E "^SLF4J|NativeCodeLoader"; return ${PIPESTATUS[0]}; }
