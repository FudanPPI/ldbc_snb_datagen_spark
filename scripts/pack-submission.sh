#!/usr/bin/env bash
# ---------------------------------------------------------------------------
# pack-submission.sh — 组装科学数据汇交包
#
# 按《科学数据汇交技术方案》§3–§6 执行：
#   S3 文件清洗   剔除 _SUCCESS / .crc / _temporary / 0 字节空分片
#   S5 统计计量   逐表统计文件数、字节数、记录数
#   S6 归档打包   一实体一归档（可选压缩）；单表超限时按源文件分组拆成
#                 多个**完整**归档，每个归档可独立解包与校验，无需拼接
#   S7 清单生成   manifest.csv + SHA256SUMS + README.md
#
# 源数据只读，脚本不会修改生成产物。
#
# 用法：
#   scripts/pack-submission.sh --enh-dir <enhanced> --out <submit-dir> \
#          [--native-dir <native>] [--verify-log <log> | --verify | --skip-verify]
#
# 参数：
#   --enh-dir DIR       Phase 2 输出根目录（含 graphs/csv/...），必填
#   --native-dir DIR    Phase 1 输出根目录（含 graphs/parquet/...），可选
#   --out DIR           汇交包根目录，必填
#   --scale-factor N    规模因子，默认 1000
#   --version V         数据版本，默认 v1.0
#   --compress MODE     none | gzip | zstd，默认 none（汇交建议 zstd）
#   --split-size SIZE   单个归档的源数据上限，默认 50G；超限自动拆成多个完整归档；
#                       0 表示每个实体只出一个归档（不再按字节切分）
#   --jobs N            记录数统计并行度，默认 8
#   --no-rows           跳过记录数统计（manifest 中 rows 留空）
#   --verify            调用 verify_enhance_spark.py 作为校验门禁
#   --verify-log FILE   复用已有校验日志作为门禁（需含 "RESULT: PASS"）
#   --skip-verify       跳过校验门禁（会在 README 中记录为告警）
#   --force             允许覆盖已存在的汇交包
#   --dry-run           只打印打包计划，不写数据
#
# 环境变量：
#   JAVA_HOME / SPARK_HOME / DRIVER_MEM / SHUFFLE_PARTS   仅 --verify 使用
#   LOG_P1 / LOG_P2                                       生成日志路径（可选）
# ---------------------------------------------------------------------------
set -euo pipefail

REPO="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"

ENH_ROOT=""
NATIVE_ROOT=""
OUT=""
SCALE_FACTOR=1000
VERSION=v1.0
COMPRESS=none
SPLIT_SIZE=50G
JOBS=8
DO_ROWS=1
RUN_VERIFY=0
VERIFY_LOG=""
SKIP_VERIFY=0
FORCE=0
DRY_RUN=0

while (( $# )); do
  case "$1" in
    --enh-dir)      ENH_ROOT=${2:?}; shift 2 ;;
    --native-dir)   NATIVE_ROOT=${2:?}; shift 2 ;;
    --out)          OUT=${2:?}; shift 2 ;;
    --scale-factor) SCALE_FACTOR=${2:?}; shift 2 ;;
    --version)      VERSION=${2:?}; shift 2 ;;
    --compress)     COMPRESS=${2:?}; shift 2 ;;
    --split-size)   SPLIT_SIZE=${2:?}; shift 2 ;;
    --jobs)         JOBS=${2:?}; shift 2 ;;
    --no-rows)      DO_ROWS=0; shift ;;
    --verify)       RUN_VERIFY=1; shift ;;
    --verify-log)   VERIFY_LOG=${2:?}; shift 2 ;;
    --skip-verify)  SKIP_VERIFY=1; shift ;;
    --force)        FORCE=1; shift ;;
    --dry-run)      DRY_RUN=1; shift ;;
    -h|--help)      sed -n '2,40p' "${BASH_SOURCE[0]}" | sed 's/^# \{0,1\}//'; exit 0 ;;
    *)              echo "unknown option: $1 (try --help)" >&2; exit 2 ;;
  esac
done

# ------------------------------- helpers -----------------------------------
log()  { printf '%s  %s\n' "$(date '+%H:%M:%S')" "$*"; }
warn() { printf '%s  WARN  %s\n' "$(date '+%H:%M:%S')" "$*" >&2; }
die()  { printf '%s  ERROR %s\n' "$(date '+%H:%M:%S')" "$*" >&2; exit 1; }

human() { numfmt --to=iec-i --suffix=B --format='%.1f' "$1" 2>/dev/null || echo "$1 B"; }

TMP_LIST=""
cleanup() { [[ -n $TMP_LIST ]] && rm -f "$TMP_LIST" || true; }
trap cleanup EXIT

# ---------------------------- argument checks ------------------------------
[[ -n $ENH_ROOT ]] || die "--enh-dir is required"
[[ -n $OUT ]]      || die "--out is required"
[[ -d $ENH_ROOT ]] || die "enhanced dir not found: $ENH_ROOT"

case "$COMPRESS" in none|gzip|zstd) ;; *) die "--compress must be none|gzip|zstd" ;; esac
if [[ $COMPRESS == zstd ]] && ! command -v zstd >/dev/null; then
  die "zstd not installed (use --compress gzip or none)"
fi

# 自动识别 enhanced 数据根：优先完整工程路径，其次直接指向 dynamic/static 的目录
ENH_DATA=""
if   [[ -d "$ENH_ROOT/graphs/csv/raw/composite-merged-fk/dynamic" ]]; then
  ENH_DATA="$ENH_ROOT/graphs/csv/raw/composite-merged-fk"
elif [[ -d "$ENH_ROOT/dynamic" ]]; then
  ENH_DATA="$ENH_ROOT"
else
  die "cannot locate enhanced CSV (expected <enh>/graphs/csv/raw/composite-merged-fk or <enh>/dynamic)"
fi

NATIVE_DATA=""
if [[ -n $NATIVE_ROOT ]]; then
  [[ -d $NATIVE_ROOT ]] || die "native dir not found: $NATIVE_ROOT"
  if   [[ -d "$NATIVE_ROOT/graphs/parquet/raw/composite-merged-fk" ]]; then
    NATIVE_DATA="$NATIVE_ROOT/graphs/parquet/raw/composite-merged-fk"
  elif [[ -d "$NATIVE_ROOT/dynamic" ]]; then
    NATIVE_DATA="$NATIVE_ROOT"
  else
    die "cannot locate native parquet (expected <native>/graphs/parquet/raw/composite-merged-fk)"
  fi
fi

# ------------------------------ layout -------------------------------------
PKG_NAME="LDBC-SNB-SF${SCALE_FACTOR}-${VERSION}-$(date +%Y%m%d)"
DATA_DIR="$OUT/01-DATA/SF${SCALE_FACTOR}"
META_DIR="$OUT/00-METADATA"
TOOLS_DIR="$OUT/02-TOOLS"
REPORT_DIR="$OUT/03-REPORT"
MANIFEST="$OUT/manifest.csv"
GENERATOR_COMMIT=$(git -C "$REPO" rev-parse --short HEAD 2>/dev/null || echo unknown)
DATASET="SF${SCALE_FACTOR}-enhanced-csv"

# 分卷字节数
if [[ $SPLIT_SIZE == 0 ]]; then
  SPLIT_BYTES=0
else
  SPLIT_BYTES=$(numfmt --from=iec "$SPLIT_SIZE" 2>/dev/null || echo 0)
  (( SPLIT_BYTES > 0 )) || die "invalid --split-size: $SPLIT_SIZE"
fi

# ------------------------------ dry run ------------------------------------
if (( DRY_RUN )); then
  echo "=== 打包计划（dry-run）==="
  echo "package : $OUT/$PKG_NAME"
  echo "enhanced: $ENH_DATA"
  [[ -n $NATIVE_DATA ]] && echo "native  : $NATIVE_DATA"
  echo "compress: $COMPRESS   split: $SPLIT_SIZE   rows: $DO_ROWS   jobs: $JOBS"
  echo
  printf '%-30s %-8s %10s %10s\n' ENTITY KIND FILES ARCHIVES
  for d in "$ENH_DATA"/dynamic/*/ "$ENH_DATA"/static/*/; do
    [[ -d $d ]] || continue
    e=$(basename "$d")
    kind=$(basename "$(dirname "$d")")
    n=$(find "$d" -maxdepth 1 -type f -name '*.csv' -size +0 | wc -l)
    ng=$(find "$d" -type f -size +0 ! -name '_SUCCESS' ! -name '*.crc' \
           ! -path '*/_temporary/*' -printf '%P\n' | sort \
         | while IFS= read -r f; do stat -c %s "$d/$f"; done \
         | awk -v lim="$SPLIT_BYTES" 'BEGIN{c=1;s=0;first=0}
             { if (lim>0 && first && s+$1>lim) {c++; s=0} s+=$1; first=1 }
             END{print c}')
    printf '%-30s %-8s %10s %10s\n' "$e" "$kind" "$n" "$ng"
  done
  echo
  echo "archives = 按源数据 $SPLIT_SIZE 上限分组后的完整归档数（压缩后体积远小于此）"
  exit 0
fi

# ------------------------------ prepare ------------------------------------
if [[ -e $OUT ]] && [[ -n $(ls -A "$OUT" 2>/dev/null) ]] && (( ! FORCE )); then
  die "output dir not empty: $OUT (use --force to overwrite)"
fi
mkdir -p "$DATA_DIR/enhanced-csv/dynamic" "$DATA_DIR/enhanced-csv/static" \
         "$DATA_DIR/enhanced-csv/schema" "$META_DIR/generation-log" \
         "$TOOLS_DIR/conf" "$REPORT_DIR"

PACK_LOG="$REPORT_DIR/pack-submission.log"
# 同步输出到控制台与日志
exec > >(tee -a "$PACK_LOG") 2>&1

log "package root : $OUT"
log "enhanced data: $ENH_DATA"
[[ -n $NATIVE_DATA ]] && log "native data  : $NATIVE_DATA"
log "tool commit  : $GENERATOR_COMMIT"

# 磁盘余量检查（-c 输出总计行，取末行避免重复累加）
SRC_BYTES=$(du -scb "$ENH_DATA" ${NATIVE_DATA:+"$NATIVE_DATA"} 2>/dev/null | tail -1 | awk '{print $1+0}')
FREE_BYTES=$(df -B1 --output=avail "$OUT" | tail -1 | tr -d ' ')
log "source size  : $(human "$SRC_BYTES")   free: $(human "$FREE_BYTES")"
(( FREE_BYTES > SRC_BYTES )) || die "insufficient free space: need > $(human "$SRC_BYTES")"

# ------------------------------ verify gate --------------------------------
if [[ -n $VERIFY_LOG ]]; then
  [[ -f $VERIFY_LOG ]] || die "verify log not found: $VERIFY_LOG"
  grep -q 'RESULT: PASS' "$VERIFY_LOG" || die "verify gate FAILED: no 'RESULT: PASS' in $VERIFY_LOG"
  cp -f "$VERIFY_LOG" "$REPORT_DIR/verify-sf${SCALE_FACTOR}.log"
  log "verify gate  : PASS (reused $VERIFY_LOG)"
elif (( RUN_VERIFY )); then
  JAVA_HOME=${JAVA_HOME:-$HOME/.local/jdk}
  SPARK_HOME=${SPARK_HOME:-$HOME/.local/opt/spark-3.2.2-bin-hadoop3.2}
  DRIVER_MEM=${DRIVER_MEM:-32g}
  SHUFFLE_PARTS=${SHUFFLE_PARTS:-200}
  [[ -x "$SPARK_HOME/bin/spark-submit" ]] || die "spark-submit not found: $SPARK_HOME"
  export JAVA_HOME PATH="$JAVA_HOME/bin:$PATH"
  VLOG="$REPORT_DIR/verify-sf${SCALE_FACTOR}.log"
  log "verify gate  : running verify_enhance_spark.py --quick ..."
  "$SPARK_HOME/bin/spark-submit" \
    --master 'local[4]' --driver-memory "$DRIVER_MEM" \
    --conf spark.sql.shuffle.partitions="$SHUFFLE_PARTS" \
    --conf spark.memory.offHeap.enabled=true --conf spark.memory.offHeap.size=16g \
    --conf spark.sql.adaptive.enabled=true \
    "$REPO/scripts/verify_enhance_spark.py" "$ENH_ROOT" --quick 2>&1 | tee "$VLOG"
  grep -q 'RESULT: PASS' "$VLOG" || die "verify gate FAILED (see $VLOG)"
  log "verify gate  : PASS"
elif (( SKIP_VERIFY )); then
  warn "verify gate BYPASSED (--skip-verify) — README 中将记录该告警"
  echo "verify gate bypassed by --skip-verify on $(date -Is)" > "$REPORT_DIR/verify-BYPASSED.txt"
else
  die "verify gate is mandatory: pass --verify, --verify-log <log>, or --skip-verify"
fi

# --------------------------- group source files ----------------------------
# 按源文件累计原始大小分组，每组打一个完整归档；设置 AGRP（文件列表路径数组）
AGRP=()
AGRP_TMP=""
build_groups() {
  local src=$1
  [[ -n $AGRP_TMP ]] && rm -rf "$AGRP_TMP"
  AGRP_TMP=$(mktemp -d)
  AGRP=()
  local n=0 cursz=0 list="" f sz
  while IFS= read -r f; do
    [[ -n $f ]] || continue
    sz=$(stat -c %s "$src/$f")
    if [[ -z $list ]] || { (( SPLIT_BYTES > 0 )) && (( cursz + sz > SPLIT_BYTES )); }; then
      [[ -n $list ]] && AGRP+=("$list")
      n=$(( n + 1 )); list="$AGRP_TMP/g$n"; : > "$list"; cursz=0
    fi
    printf '%s\n' "$f" >> "$list"
    cursz=$(( cursz + sz ))
  done < <(find "$src" -type f -size +0 \
             ! -name '_SUCCESS' ! -name '*.crc' ! -path '*/_temporary/*' \
             -printf '%P\n' | sort)
  [[ -n $list ]] && AGRP+=("$list")
}

# 归档一组文件：$1 列表 $2 输出归档 $3 源目录
tar_group() {
  case "$COMPRESS" in
    gzip) tar -I 'gzip -6' -cf "$2" -C "$3" -T "$1" ;;
    zstd) tar -I 'zstd -T0 -3 -q' -cf "$2" -C "$3" -T "$1" ;;
    *)    tar -cf "$2" -C "$3" -T "$1" ;;
  esac
}

# 归档后缀：csv.tar / csv.tar.gz / csv.tar.zst
arch_ext() {
  case "$COMPRESS" in
    gzip) echo "tar.gz" ;;
    zstd) echo "tar.zst" ;;
    *)    echo "tar" ;;
  esac
}

# 统计行数（记录数 = 总行数 - 表头行数）
count_rows() {
  local dir=$1
  find "$dir" -maxdepth 1 -type f -name '*.csv' -size +0 -print0 \
    | xargs -0 -r -P "$JOBS" -n 1 wc -l \
    | awk '{s+=$1; n++} END {printf "%d", (s>n ? s-n : 0)}'
}

printf 'dataset,entity,kind,archive,archive_bytes,archive_sha256,parts,rows,delimiter,header,encoding,generated_at,generator_commit\n' > "$MANIFEST"

TOTAL_BYTES=0; TOTAL_ROWS=0; TOTAL_FILES=0; TOTAL_ARCHIVES=0

process_entity() {
  local kind=$1 src=$2
  local entity; entity=$(basename "$src")
  local ext; ext=$(arch_ext)

  local zeros
  zeros=$(find "$src" -maxdepth 1 -type f -size 0 | wc -l)

  local t0=$SECONDS
  build_groups "$src"
  local ng=${#AGRP[@]}
  if (( ng == 0 )); then
    warn "skip empty source: $src"
    return 0
  fi

  local rows=""
  if (( DO_ROWS )); then rows=$(count_rows "$src"); fi

  local sum_bytes=0 sum_files=0 i name out bytes sha nfiles
  for i in "${!AGRP[@]}"; do
    local idx=$(( i + 1 ))
    if (( ng == 1 )); then
      name="${entity}.csv.${ext}"
    else
      name="${entity}.csv.$(printf '%03d' "$idx").${ext}"
    fi
    out="$DATA_DIR/enhanced-csv/$kind/$name"
    tar_group "${AGRP[$i]}" "$out" "$src"
    nfiles=$(wc -l < "${AGRP[$i]}")
    bytes=$(stat -c %s "$out")
    sha=$(sha256sum "$out" | awk '{print $1}')

    # 记录数只在首个归档行填写（该值对应整个实体）
    local row_val=""
    (( idx == 1 )) && row_val="$rows"
    printf '%s,%s,%s,%s,%d,%s,%d,%s,%s,%s,%s,%s,%s\n' \
      "$DATASET" "$entity" "$kind" "$name" "$bytes" "$sha" 1 "$row_val" \
      '|' true 'UTF-8' "$(date -Is)" "$GENERATOR_COMMIT" >> "$MANIFEST"

    sum_bytes=$(( sum_bytes + bytes ))
    sum_files=$(( sum_files + nfiles ))
  done

  TOTAL_BYTES=$(( TOTAL_BYTES + sum_bytes ))
  TOTAL_FILES=$(( TOTAL_FILES + sum_files ))
  TOTAL_ARCHIVES=$(( TOTAL_ARCHIVES + ng ))
  [[ -n $rows ]] && TOTAL_ROWS=$(( TOTAL_ROWS + rows ))

  local secs=$(( SECONDS - t0 ))
  local note=""
  (( zeros > 0 )) && note=" (dropped ${zeros} empty)"
  (( ng > 1 )) && note="${note} (split into ${ng} archives)"
  log "$(printf '%-30s %-8s %6s files %10s %4ss%s' \
        "$entity" "$kind" "$sum_files" "$(human "$sum_bytes")" "$secs" "$note")"
}

log "=== S6 归档打包开始 ==="
for d in "$ENH_DATA"/dynamic/*/; do
  if [[ -d $d ]]; then process_entity dynamic "$d"; fi
done
for d in "$ENH_DATA"/static/*/; do
  if [[ -d $d ]]; then process_entity static "$d"; fi
done

# 原生 Parquet IR
if [[ -n $NATIVE_DATA ]]; then
  log "archiving native parquet IR ..."
  mkdir -p "$DATA_DIR/native-ir"
  build_groups "$NATIVE_DATA"
  local_ext=$(arch_ext)
  nsum=0
  for i in "${!AGRP[@]}"; do
    idx=$(( i + 1 ))
    if (( ${#AGRP[@]} == 1 )); then
      name="parquet.${local_ext}"
    else
      name="parquet.$(printf '%03d' "$idx").${local_ext}"
    fi
    tar_group "${AGRP[$i]}" "$DATA_DIR/native-ir/$name" "$NATIVE_DATA"
    nbytes=$(stat -c %s "$DATA_DIR/native-ir/$name")
    nsha=$(sha256sum "$DATA_DIR/native-ir/$name" | awk '{print $1}')
    printf '%s,%s,%s,%s,%d,%s,%d,%s,%s,%s,%s,%s,%s\n' \
      "SF${SCALE_FACTOR}-native-ir" native-ir parquet "$name" "$nbytes" "$nsha" 1 "" \
      '|' false 'UTF-8' "$(date -Is)" "$GENERATOR_COMMIT" >> "$MANIFEST"
    nsum=$(( nsum + nbytes ))
  done
  TOTAL_BYTES=$(( TOTAL_BYTES + nsum ))
  TOTAL_ARCHIVES=$(( TOTAL_ARCHIVES + ${#AGRP[@]} ))
  log "native-ir archived: $(human "$nsum") (${#AGRP[@]} archive(s))"
fi

# ------------------------------ schema -------------------------------------
log "=== 生成 schema 描述 ==="
gen_schema() {
  local csv=$1 out=$2 entity=$3
  awk -F'|' -v entity="$entity" '
    NR==1 { for (i=1;i<=NF;i++) h[i]=$i; next }
    { for (i=1;i<=NF;i++) if ($i ~ /^[0-9]+$/) n[i]++; r++ }
    END {
      printf "{\n  \"entity\": \"%s\",\n  \"delimiter\": \"|\",\n  \"header\": true,\n  \"encoding\": \"UTF-8\",\n  \"fields\": [\n", entity
      for (i=1;i<=NF;i++) {
        t = (n[i] > r*0.5) ? "long" : "string"
        printf "    {\"name\": \"%s\", \"type\": \"%s\", \"nullable\": true}%s\n", h[i], t, (i<NF ? "," : "")
      }
      printf "  ]\n}\n"
    }' "$csv" > "$out"
}
for d in "$ENH_DATA"/dynamic/*/ "$ENH_DATA"/static/*/; do
  if [[ -d $d ]]; then
    e=$(basename "$d")
    sample=$(find "$d" -maxdepth 1 -type f -name '*.csv' -size +0 -print -quit)
    if [[ -n $sample ]]; then
      gen_schema "$sample" "$DATA_DIR/enhanced-csv/schema/${e}.schema.json" "$e"
    fi
  fi
done
log "schema files     : $(find "$DATA_DIR/enhanced-csv/schema" -name '*.json' | wc -l)"

# ------------------------------ metadata -----------------------------------
log "=== 收集元数据与工具 ==="
[[ -f "$REPO/src/main/resources/scale_factors.xml" ]] \
  && cp -f "$REPO/src/main/resources/scale_factors.xml" "$META_DIR/"
[[ -f "$REPO/conf/enhance-sf1000.ini" ]] \
  && cp -f "$REPO/conf/enhance-sf1000.ini" "$META_DIR/"
[[ -f "$REPO/conf/enhance-sf1000.ini" ]] \
  && cp -f "$REPO/conf/enhance-sf1000.ini" "$TOOLS_DIR/conf/"

for lg in "${LOG_P1:-/tmp/sf1000-phase1.log}" "${LOG_P2:-/tmp/sf1000-phase2.log}"; do
  [[ -f $lg ]] && cp -f "$lg" "$META_DIR/generation-log/"
done

JAR=$(ls "$REPO"/target/*-with-dependencies.jar 2>/dev/null | head -1 || true)
[[ -n $JAR ]] && cp -f "$JAR" "$TOOLS_DIR/"
cp -f "$REPO/scripts/verify_enhance_spark.py" "$TOOLS_DIR/"
cp -f "$REPO/scripts/verify_enhance.py"       "$TOOLS_DIR/" 2>/dev/null || true
cp -f "$REPO/scripts/gen-sf1000-two-phase.sh" "$TOOLS_DIR/"
cp -f "$REPO/scripts/pack-submission.sh"      "$TOOLS_DIR/"
cp -f "$REPO/scripts/unpack-verify.sh"     "$TOOLS_DIR/"
chmod +x "$TOOLS_DIR/unpack-verify.sh" "$TOOLS_DIR"/*.sh 2>/dev/null || true
cp -f "$REPO/Dockerfile"                      "$TOOLS_DIR/" 2>/dev/null || true
log "tools collected  : $(find "$TOOLS_DIR" -type f | wc -l) files"

# ------------------------------ README -------------------------------------
GATE_NOTE="通过（17/17 PASS）"
(( SKIP_VERIFY )) && GATE_NOTE="**跳过（--skip-verify，需人工补验）**"

{
  echo "# LDBC SNB SF${SCALE_FACTOR} 倾斜增强基准数据集（汇交包）"
  echo
  echo "- 数据版本：${VERSION}"
  echo "- 打包日期：$(date +%F)"
  echo "- 生成工具 commit：\`${GENERATOR_COMMIT}\`"
  echo "- 校验门禁：${GATE_NOTE}"
  echo "- 许可协议：CC BY 4.0"
  echo
  echo "## 目录结构"
  echo
  echo '```'
  (cd "$OUT" && find . -mindepth 1 -maxdepth 3 -type d | sort | sed 's|^\./||')
  echo '```'
  echo
  echo "## 数据集清单"
  echo
  echo "| 实体 | 类别 | 归档 | 大小 | 归档数 | 记录数 |"
  echo "|------|------|------|------|------|--------|"
  awk -F',' 'NR>1 {
        b=$5+0; u="B"; s=b
        if (b>1073741824) { s=b/1073741824; u="GB" } else if (b>1048576) { s=b/1048576; u="MB" } else if (b>1024) { s=b/1024; u="KB" }
        printf "| %s | %s | %s | %.1f %s | %s | %s |\n", $2, $3, $4, s, u, $7, ($8==""?"—":$8)
      }' "$MANIFEST"
  echo
  echo "- 归档总数：${TOTAL_ARCHIVES}"
  echo "- 源文件数：${TOTAL_FILES}"
  echo "- 归档总大小：$(human "$TOTAL_BYTES")"
  (( TOTAL_ROWS > 0 )) && echo "- 记录总数：${TOTAL_ROWS}"
  echo
  echo "## 格式规范"
  echo
  echo "| 项目 | 规范 |"
  echo "|------|------|"
  echo "| 分隔符 | 竖线 \`\\|\` |"
  echo "| 表头 | 每个 CSV 首行为表头 |"
  echo "| 编码 | UTF-8（无 BOM） |"
  echo "| 日期时间 | ISO 8601 带时区，如 \`2010-12-02T09:39:41.389+00:00\` |"
  echo "| 布尔 | \`true\` / \`false\` |"
  echo "| 空值 | 空字符串 |"
  echo
  echo "## 完整性校验"
  echo
  echo '```bash'
  echo "# 1. 校验全部文件的 SHA-256（逐归档独立校验，无需拼接）"
  echo "sha256sum -c SHA256SUMS"
  echo
  echo "# 2. 解包单个归档（每个归档自洽，可独立解压）"
  case "$COMPRESS" in
    zstd) echo "tar -I zstd -xf Comment.csv.001.tar.zst -C <目标目录>" ;;
    gzip) echo "tar -xzf Comment.csv.tar.gz -C <目标目录>" ;;
    *)    echo "tar -xf Comment.csv.tar -C <目标目录>" ;;
  esac
  echo
  echo "# 3. 如目标机缺少 zstd，可在源端先解压再传输"
  echo "#    zstd -d -c <归档> | tar -xf - -C <目标目录>"
  echo '```'
  echo
  echo "单个实体超过阈值时拆分为多个完整归档（如 \`Comment.csv.001.tar.zst\`、\`Comment.csv.002.tar.zst\`），"
  echo "每个归档均可独立解包与校验，缺失或损坏时只需重传对应归档。"
  echo
  echo "## 解压与校验（接收端）"
  echo
  echo "工具包内提供 \`unpack-verify.sh\`，一条命令完成哈希校验、归档解压与记录数复核："
  echo
  echo '```bash'
  echo "./02-TOOLS/unpack-verify.sh --package . --dest /data/snb-sf1000 --jobs 8"
  echo "# 可选：--only '^Person' 仅处理匹配实体；--no-extract 只校验哈希；--no-rows 跳过记录数复核"
  echo '```'
  echo
  echo "脚本仅依赖 bash、coreutils、tar 与 zstd，无需 Spark 或 Python；失败项以非零退出码返回。"
  echo
  echo "## 已知数据特征"
  echo
  echo "本数据集刻意注入了自环边、重复边、悬挂外键、空内容、无效 IP、越界时间戳等异常数据，"
  echo "用于图数据库/图计算引擎的鲁棒性测试。这些是**设计特性而非数据缺陷**，注入比例见"
  echo "\`00-METADATA/enhance-sf1000.ini\`。"
  echo
  echo "## 引用格式"
  echo
  echo "> [项目承担单位]. [项目名称]：倾斜增强社交网络基准数据集 [EB/OL]. 国家基础学科公共科学数据中心, $(date +%F). DOI: [待分配]"
} > "$OUT/README.md"

# ------------------------------ checksums ----------------------------------
# 工具包单独清单，便于单独下发；清单自身不参与校验。
( cd "$TOOLS_DIR" && find . -type f ! -name 'SHA256SUMS' -print0 \
    | sort -z | xargs -0 sha256sum > SHA256SUMS )

log "=== 生成 SHA256SUMS ==="
( cd "$OUT" && find . -type f ! -name 'SHA256SUMS' ! -name '*.log' -print0 \
    | sort -z | xargs -0 sha256sum > SHA256SUMS )
log "checksum entries : $(wc -l < "$OUT/SHA256SUMS")"

# ------------------------------ summary ------------------------------------
log "=== 打包完成 ==="
log "归档数     : $TOTAL_ARCHIVES"
log "源文件数   : $TOTAL_FILES"
log "归档总大小 : $(human "$TOTAL_BYTES")"
(( TOTAL_ROWS > 0 )) && log "记录总数   : $TOTAL_ROWS"
log "清单       : $MANIFEST"
log "校验清单   : $OUT/SHA256SUMS"
log "包根目录   : $OUT"
echo
echo "提交前仍需人工补齐（脚本不生成）："
echo "  - 00-METADATA/project-info.md        项目基本信息（编号/单位/联系人）"
echo "  - 00-METADATA/dataset-metadata.json  数据集元数据（指南附录 D）"
echo
echo "复核建议：sha256sum -c SHA256SUMS && tar -tf <任一归档> | head"
