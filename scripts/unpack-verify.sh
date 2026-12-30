#!/usr/bin/env bash
# ---------------------------------------------------------------------------
# unpack-verify.sh —— 汇交包接收端解压与校验脚本
#
# 供数据管理方在接收汇交包后使用，完成三件事：
#   1. 全量校验 SHA-256（对照包根目录 SHA256SUMS）
#   2. 解压 01-DATA 下的全部归档到目标目录
#   3. 按 manifest.csv 复核每个实体的记录数
#
# 仅依赖 bash、coreutils（sha256sum/wc/awk）与 tar；归档为 .tar.zst 时需 zstd。
#
# 用法：
#   ./unpack-verify.sh --package <汇交包根目录> --dest <解压目标目录> [选项]
#
# 选项：
#   --package DIR    汇交包根目录（含 manifest.csv、SHA256SUMS、01-DATA），必填
#   --dest DIR       解压目标目录，必填（--no-extract 时可省略）
#   --jobs N         并行度，默认 4
#   --only REGEX     只处理实体名匹配该正则的归档，如 '^Person'
#   --no-extract     只校验哈希，不解压
#   --no-rows        跳过记录数复核
#   --skip-hash      跳过全量 SHA-256 校验（不推荐）
#   -h, --help       显示帮助
#
# 退出码：0 全部通过；1 参数或环境错误；2 校验失败
# ---------------------------------------------------------------------------
set -euo pipefail

PKG=""
DEST=""
JOBS=4
ONLY=""
DO_EXTRACT=1
DO_ROWS=1
DO_HASH=1

die() { echo "ERROR: $*" >&2; exit 1; }
log() { echo "[$(date +%H:%M:%S)] $*"; }

usage() { sed -n '2,30p' "$0" | sed 's/^# \{0,1\}//'; exit 0; }

while (( $# )); do
  case "$1" in
    --package)    PKG=$2; shift 2 ;;
    --dest)       DEST=$2; shift 2 ;;
    --jobs)       JOBS=$2; shift 2 ;;
    --only)       ONLY=$2; shift 2 ;;
    --no-extract) DO_EXTRACT=0; shift ;;
    --no-rows)    DO_ROWS=0; shift ;;
    --skip-hash)  DO_HASH=0; shift ;;
    -h|--help)    usage ;;
    *) die "unknown argument: $1" ;;
  esac
done

[[ -n $PKG ]]  || die "--package is required"
[[ -d $PKG ]]  || die "package not found: $PKG"
(( DO_EXTRACT )) && [[ -n $DEST ]] || { (( DO_EXTRACT )) && die "--dest is required when extracting"; }

MANIFEST="$PKG/manifest.csv"
[[ -f $MANIFEST ]] || die "manifest.csv not found in $PKG"

command -v sha256sum >/dev/null || die "sha256sum not found"
command -v tar       >/dev/null || die "tar not found"

# ---------- 归档解压命令 ------------------------------------------------
extract_one() {
  local f=$1 out=$2
  mkdir -p "$out"
  case "$f" in
    *.tar.zst) tar -I zstd -xf "$f" -C "$out" ;;
    *.tar.gz)  tar -xzf "$f" -C "$out" ;;
    *.tar)     tar -xf "$f" -C "$out" ;;
    *)         echo "SKIP unknown archive type: $f" >&2; return 1 ;;
  esac
}
export -f extract_one

# ---------- 1. 全量哈希校验 --------------------------------------------
if (( DO_HASH )); then
  [[ -f "$PKG/SHA256SUMS" ]] || die "SHA256SUMS not found in $PKG"
  log "校验 SHA-256（$(wc -l < "$PKG/SHA256SUMS") 个文件）..."
  if ( cd "$PKG" && sha256sum -c SHA256SUMS > /tmp/unpack-verify-hash.log 2>&1 ); then
    log "SHA-256 全部通过"
  else
    echo "SHA-256 校验失败：" >&2
    grep -v ': OK$' /tmp/unpack-verify-hash.log >&2 || true
    exit 2
  fi
fi

# ---------- 2. 解压 -----------------------------------------------------
# manifest 列：dataset,entity,kind,archive,archive_bytes,archive_sha256,parts,rows,...
mapfile -t ROWS_ARR < <(tail -n +2 "$MANIFEST")

FAIL=0
EXTRACTED=0
if (( DO_EXTRACT )); then
  log "解压归档到 $DEST ..."
  while IFS=, read -r dataset entity kind archive _bytes _sha _parts rows _rest; do
    [[ -n $archive ]] || continue
    [[ -n $ONLY ]] && [[ ! $entity =~ $ONLY ]] && continue
    case "$kind" in
      dynamic|static) src="$PKG/01-DATA/SF1000/enhanced-csv/$kind/$archive"
                      out="$DEST/enhanced-csv/$kind/$entity" ;;
      parquet)        src="$PKG/01-DATA/SF1000/native-ir/$archive"
                      out="$DEST/native-ir" ;;
      *)              src="$PKG/01-DATA/$archive"; out="$DEST/misc" ;;
    esac
    if [[ ! -f $src ]]; then echo "MISSING: $src" >&2; FAIL=$(( FAIL + 1 )); continue; fi
    if extract_one "$src" "$out"; then
      EXTRACTED=$(( EXTRACTED + 1 ))
    else
      echo "FAILED to extract: $src" >&2; FAIL=$(( FAIL + 1 ))
    fi
  done < <(printf '%s\n' "${ROWS_ARR[@]:-}")
  log "解压完成：$EXTRACTED 个归档"
fi

# ---------- 3. 记录数复核 ----------------------------------------------
if (( DO_ROWS )) && (( DO_EXTRACT )); then
  log "按 manifest.csv 复核记录数 ..."
  CHECKED=0
  MISMATCH=0
  while IFS=, read -r dataset entity kind archive _bytes _sha _parts rows _rest; do
    [[ -n $rows ]] || continue          # 拆分归档仅首行记录整表值
    [[ -n $ONLY ]] && [[ ! $entity =~ $ONLY ]] && continue
    case "$kind" in
      dynamic|static) dir="$DEST/enhanced-csv/$kind/$entity" ;;
      parquet)        continue ;;       # parquet 不在记录数复核范围
      *)              continue ;;
    esac
    [[ -d $dir ]] || { echo "MISSING dir: $dir" >&2; MISMATCH=$(( MISMATCH + 1 )); continue; }
    local_total=$(find "$dir" -maxdepth 1 -type f -name '*.csv' -size +0 -print0 \
                  | xargs -0 -r -P "$JOBS" -n 1 wc -l 2>/dev/null \
                  | awk '{s+=$1; n++} END{print s-n+0}')
    CHECKED=$(( CHECKED + 1 ))
    if [[ "$local_total" == "$rows" ]]; then
      printf '  %-32s %12s OK\n' "$entity" "$rows"
    else
      printf '  %-32s manifest=%s actual=%s MISMATCH\n' "$entity" "$rows" "$local_total"
      MISMATCH=$(( MISMATCH + 1 ))
    fi
  done < <(printf '%s\n' "${ROWS_ARR[@]:-}")
  log "记录数复核：$CHECKED 项，$MISMATCH 项不一致"
  (( MISMATCH == 0 )) || FAIL=$(( FAIL + MISMATCH ))
fi

# ---------- 汇总 -------------------------------------------------------
if (( FAIL > 0 )); then
  log "FAIL：$FAIL 项未通过"
  exit 2
fi
log "PASS：归档校验、解压与记录数复核全部通过"
exit 0
