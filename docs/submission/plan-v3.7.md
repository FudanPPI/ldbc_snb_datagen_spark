# 7.3 数据集 2023YFB4502703-001~003 汇交方案

## 7.3.1 目录结构

汇交包以根目录 `LDBC-SNB-SF1000-v1.0-20261111/` 为唯一入口，三个数据集按目录边界划分：`01-DATA/SF1000/enhanced-csv/` 对应 -001，`01-DATA/SF1000/native-ir/` 对应 -002，`02-TOOLS/` 对应 -003。元数据、校验日志与完整性清单作为支撑材料随包提交，不单独编号。

```
LDBC-SNB-SF1000-v1.0-20261111/          # 汇交包根目录
├── README.md                           # 目录说明、格式规范与复核命令
├── 00-METADATA/                        # 元数据、参数与版本冻结记录
│   ├── project-info.md                 # 项目基本信息（附录 C）
│   ├── dataset-metadata.json           # 三个数据集的元数据（附录 D）
│   ├── enhance-sf1000.ini              # 增强参数、注入比例与随机种子
│   ├── scale_factors.xml               # LDBC 规模因子配置（SF1000）
│   ├── generator-commit.txt            # 生成代码版本（8c34a99d）
│   └── tool-sha256.txt                 # 生成工具 JAR 校验和
├── 01-DATA/SF1000/                     # 基准数据集
│   ├── enhanced-csv/                   # 数据集 -001：倾斜增强 CSV
│   │   ├── dynamic/                    # 14 个动态实体，39 个归档
│   │   │   ├── Person.csv.tar.zst              # 单卷
│   │   │   ├── Person_knows_Person.csv.tar.zst # 单卷
│   │   │   ├── Comment.csv.001.tar.zst ... Comment.csv.008.tar.zst   # 拆卷
│   │   │   ├── Person_likes_Comment.csv.001.tar.zst ... .005.tar.zst # 拆卷
│   │   │   ├── Post.csv.001.tar.zst ... Post.csv.003.tar.zst         # 拆卷
│   │   │   └── ...                             # 其余动态实体见 7.3.2
│   │   ├── static/                     # 4 个静态实体，4 个归档
│   │   │   ├── Organisation.csv.tar.zst
│   │   │   ├── Place.csv.tar.zst
│   │   │   ├── Tag.csv.tar.zst
│   │   │   └── TagClass.csv.tar.zst
│   │   └── schema/                     # 18 个字段定义 JSON，一实体一份
│   │       ├── Person.schema.json
│   │       ├── Comment.schema.json
│   │       └── ...
│   └── native-ir/                      # 数据集 -002：原生 Parquet 中间表示
│       ├── parquet.001.tar.zst
│       ├── parquet.002.tar.zst
│       ├── parquet.003.tar.zst
│       └── parquet.004.tar.zst         # 4 卷合计 4,918 个 parquet 分片
├── 02-TOOLS/                           # 数据集 -003：生成与校验工具包
│   ├── conf/
│   │   └── enhance-sf1000.ini          # 增强参数文件
│   ├── ldbc_snb_datagen_2.12_spark3.2-0.6.0-enhance-jar-with-dependencies.jar
│   ├── gen-sf1000-two-phase.sh         # 两阶段生成流程脚本
│   ├── pack-submission.sh              # 汇交包组装脚本
│   ├── verify_enhance_spark.py         # 17 项校验（Spark SQL 全量版）
│   ├── verify_enhance.py               # 行式快速门禁校验
│   ├── unpack-verify.sh                # 接收端解压与校验脚本
│   ├── Dockerfile                      # 运行环境构建文件
│   └── SHA256SUMS                      # 工具包独立校验清单
├── 03-REPORT/                          # 校验日志与打包日志
│   ├── verify-sf1000.log               # 17 项校验记录
│   └── pack-submission.log             # 打包过程记录
├── manifest.csv                        # 逐归档清单（实体、记录数、字节数、SHA-256）
└── SHA256SUMS                          # 全量校验和
```

目录与数据集对应关系及产物规模如下：

| 目录 | 数据集编号 | 归档数 | 容量 |
|------|-----------|-------|------|
| `01-DATA/SF1000/enhanced-csv/dynamic/` | 2023YFB4502703-001 | 39 | 222.5 GiB（压缩后） |
| `01-DATA/SF1000/enhanced-csv/static/` | 2023YFB4502703-001 | 4 | 0.4 MiB（压缩后） |
| `01-DATA/SF1000/native-ir/` | 2023YFB4502703-002 | 4 | 150.3 GiB（压缩后，原始 197 GB） |
| `02-TOOLS/` | 2023YFB4502703-003 | — | 52 MB |
| 合计传输单元 | — | **47** | 约 373 GiB（压缩后） |

说明：

1. 源数据约 3.9 万个 CSV 分片，按实体归档后压缩为 47 个传输单元，避免小文件直传导致的元数据膨胀与传输低效。
2. `schema/` 为 -001 的机器可读字段定义，供接收方自动建表与类型推断，字段内容见 7.3.3。
3. `00-METADATA/generation-log/` 不单独设目录：生成与校验的运行记录统一存放于 `03-REPORT/`，避免日志分散。

## 7.3.2 命名规则

目录名、文件名统一采用 UTF-8、小写英文与下划线，不使用空格与中文；归档内的原始分片名保留不变，以维持与生成日志的对应关系。具体规则如下：

| 对象 | 规则 | 示例 |
|------|------|------|
| 汇交包根目录 | `LDBC-SNB-SF<规模>-<版本>-<日期>` | `LDBC-SNB-SF1000-v1.0-20261111/` |
| 单卷归档 | `<实体名>.csv.tar.zst`，源数据未超 50 GB 时一实体一卷 | `dynamic/Person.csv.tar.zst` |
| 拆卷归档 | `<实体名>.csv.<三位序号>.tar.zst`，源数据超 50 GB 时按文件边界分组 | `dynamic/Comment.csv.003.tar.zst` |
| 静态实体归档 | 同单卷命名规则 | `static/TagClass.csv.tar.zst` |
| Parquet 归档 | `parquet.<三位序号>.tar.zst`，原生 IR 按 50 GB 分组，固定 4 卷 | `native-ir/parquet.001.tar.zst` |
| CSV 归档内分片 | 保留 Spark 原始文件名，扁平存放、不含目录层级 | 解包后得到 `part-00000-07188564-...-c000.csv` |
| Parquet 归档内分片 | 保留 `<dynamic\|static>/<实体名>/` 层级与原始文件名 | `dynamic/Comment/part_0_0.snappy.parquet` |
| 数据集编号 | `<课题编号>-<序号>`，仅用于元数据与清单，不作目录名 | `2023YFB4502703-001` |

补充约定：

1. 序号为三位零填充（`001`–`008`），保证字典序与生成顺序一致；单一实体只有一个归档时不加序号。
2. CSV 归档内部为扁平结构，解包后直接得到该实体的 `part-*.csv` 文件，不产生实体子目录；Parquet 归档保留实体子目录，以区分同名分片号。
3. 扩展名 `.tar.zst` 表示"完整 tar 包 + zstd 压缩"，每个归档均为自洽单元，可独立解包、独立校验，无需按序号拼接。
4. 归档封包后不可变；如需变更，升版本号（`v1.1`）并以新日期重新汇交。

## 7.3.3 字段规范

### （一）数据集 2023YFB4502703-001：倾斜增强 CSV

#### 1. 通用格式

| 项目 | 规范 |
|------|------|
| 分隔符 | 竖线 `\|`，字段内不出现该字符 |
| 表头 | 每个 CSV 文件首行为表头，字段名与 `schema/<Entity>.schema.json` 完全一致 |
| 编码 | UTF-8，无 BOM |
| 换行 | LF（`\n`） |
| 日期时间 | ISO 8601 带时区，如 `2010-12-02T09:39:41.389+00:00`；空值表示该记录未删除或该属性缺失 |
| 布尔 | `true` / `false` |
| 空值 | 空字符串（连续两个分隔符之间无内容） |
| 整数 | 十进制文本，无千分位、无前导零 |

#### 2. 公共字段

| 字段 | 类型 | 含义 |
|------|------|------|
| `creationDate` | string | 记录产生时间（实体为创建时间，关系为关系建立时间），ISO 8601 带时区 |
| `deletionDate` | string | 记录删除时间，ISO 8601 带时区；仿真期末统一删除的记录记为 `2019-12-30T00:00:00.000+00:00`，未删除时为空串 |
| `explicitlyDeleted` | string | 是否为显式删除，取值 `true` / `false`，仅含 `explicitlyDeleted` 列的实体与关系表提供 |
| `id` | long | 实体主键，全局唯一、单调递增，由生成器分配并经稠密重映射 |

#### 3. 实体与关系字段清单

字段顺序即 CSV 列顺序。实体主键统一为 `id`；关系表不设独立主键，以两端实体主键组合唯一标识；外键命名规则为"目标实体名 + `Id`"（首字母大写），如 `CreatorPersonId`、`LocationCountryId`。

**动态实体与关系（14 张）**

| 表名 | 主键 / 端点 | 字段数 | 字段序列 |
|------|------------|-------|---------|
| Person | `id` | 13 | creationDate, deletionDate, explicitlyDeleted, id, firstName, lastName, gender, birthday, locationIP, browserUsed, LocationCityId, language, email |
| Post | `id` | 13 | creationDate, deletionDate, explicitlyDeleted, id, imageFile, locationIP, browserUsed, language, content, length, CreatorPersonId, ContainerForumId, LocationCountryId |
| Comment | `id` | 12 | creationDate, deletionDate, explicitlyDeleted, id, locationIP, browserUsed, content, length, CreatorPersonId, LocationCountryId, ParentPostId, ParentCommentId |
| Forum | `id` | 6 | creationDate, deletionDate, explicitlyDeleted, id, title, ModeratorPersonId |
| Person_knows_Person | Person1Id, Person2Id | 5 | creationDate, deletionDate, explicitlyDeleted, Person1Id, Person2Id |
| Person_likes_Post | PersonId, PostId | 5 | creationDate, deletionDate, explicitlyDeleted, PersonId, PostId |
| Person_likes_Comment | PersonId, CommentId | 5 | creationDate, deletionDate, explicitlyDeleted, PersonId, CommentId |
| Person_hasInterest_Tag | PersonId, TagId | 4 | creationDate, deletionDate, PersonId, TagId |
| Person_studyAt_University | PersonId, UniversityId | 5 | creationDate, deletionDate, PersonId, UniversityId, classYear |
| Person_workAt_Company | PersonId, CompanyId | 5 | creationDate, deletionDate, PersonId, CompanyId, workFrom |
| Forum_hasMember_Person | ForumId, PersonId | 5 | creationDate, deletionDate, explicitlyDeleted, ForumId, PersonId |
| Forum_hasTag_Tag | ForumId, TagId | 4 | creationDate, deletionDate, ForumId, TagId |
| Post_hasTag_Tag | PostId, TagId | 4 | creationDate, deletionDate, PostId, TagId |
| Comment_hasTag_Tag | CommentId, TagId | 4 | creationDate, deletionDate, CommentId, TagId |

**静态实体（4 张）**

| 表名 | 主键 | 字段数 | 字段序列 |
|------|------|-------|---------|
| Organisation | `id` | 5 | id, type, name, url, LocationPlaceId |
| Place | `id` | 5 | id, name, url, type, PartOfPlaceId |
| Tag | `id` | 4 | id, name, url, TypeTagClassId |
| TagClass | `id` | 4 | id, name, url, SubclassOfTagClassId |

#### 4. 字段级语义要点

1. `Comment.ParentPostId` 与 `Comment.ParentCommentId` 互斥，同一 Comment 记录有且仅有一列非空，用于区分"回复帖子"与"回复评论"。
2. `Post.imageFile` 在纯文本帖子中为空；`Post.content` 与 `Comment.content` 存在按配置注入的空内容与缺省属性，属预设鲁棒性测试特征。
3. `locationIP` 存在注入的非法值 `999.999.999.999`；`creationDate` 存在注入的越界时间戳，均属预设特征，比例见 `00-METADATA/enhance-sf1000.ini`。
4. `Person_knows_Person` 存在注入的自环边（`Person1Id = Person2Id`）与重复边（端点对重复），分析度数分布前建议先过滤。
5. `Person_likes_Post`、`Person_likes_Comment` 存在注入的悬挂外键（引用不存在的 Post/Comment），比例为 1%。
6. `birthday` 为日期字符串；`length` 为内容字符长度（整数）；`workFrom`、`classYear` 为整数。

#### 5. 机器可读字段定义

每个实体对应 `schema/<Entity>.schema.json` 一份，结构如下（以 Person 为例）：

```json
{
  "entity": "Person",
  "delimiter": "|",
  "header": true,
  "encoding": "UTF-8",
  "fields": [
    {"name": "creationDate", "type": "string", "nullable": true},
    {"name": "id", "type": "long", "nullable": true}
  ]
}
```

`type` 取值 `string` 或 `long`：`string` 对应 CSV 文本列（含日期、布尔、内容），`long` 对应 64 位整数列。接收方可直接据此生成建表语句，无需人工推断。

### （二）数据集 2023YFB4502703-002：原生 Parquet 中间表示

#### 1. 存储布局

```
native-ir/parquet.00X.tar.zst
└── dynamic|static/<实体名>/part_<分块号>_<序号>.snappy.parquet
```

4 个归档合计 4,918 个分片，覆盖 14 个动态实体与 4 个静态实体；按实体目录组织，同一实体的分片可能跨多个归档（如 Comment 分布于 001–003 卷），解包后需按目录合并读取。

#### 2. 字段规范

| 项目 | 规范 |
|------|------|
| 字段集合 | 与 -001 同名实体的字段名、字段顺序完全一致，共 18 个实体目录 |
| 时间字段 | `creationDate`、`deletionDate`、`birthday` 以 `long` 存储，不再转 ISO 8601 字符串 |
| 布尔字段 | `explicitlyDeleted` 以布尔类型存储 |
| 压缩 | snappy，Spark 默认配置 |
| 分块粒度 | `blockSize = 10000` 人/块，分片名中的分块号即人员块编号 |
| 分片命名 | `part_<分块号>_<序号>.snappy.parquet`，保留原始名 |

#### 3. 与 -001 的对照关系

- 记录数：Person 原生 3,505,000 条，增强版 3,606,000 条，差额 101,000 条为倾斜增强预留人员（supernode 1,000 + R-MAT 100,000），其余实体记录数一致。
- 主键一致性：增强阶段的 ID 重映射为稠密双射，-002 的 `id` 与 -001 的 `id` 可通过生成日志中的映射关系逐条对照，用于追溯倾斜增强变换过程。
- 用途：作为 Phase 2 增强变换的输入与前后的质量对照基线，支撑数据集复现与校验复算。

### （三）数据集 2023YFB4502703-003：生成与校验工具包

#### 1. 参数文件 `conf/enhance-sf1000.ini`

配置为 `key = value` 形式，按六类增强模块分组，全部取值随包冻结，保证生成可复现：

| 模块 | 参数 | 取值 | 含义 |
|------|------|------|------|
| 分区倾斜 | `enhance.remap.hotEvery` | 20 | 每 20 个 Person 划入 1 个热点带，热点带规模 M = ⌈N/20⌉ |
| 拓扑倾斜 | `enhance.supernode.rate` | 0.0001 | 超级节点比例，SF1000 约 23 个 |
| 拓扑倾斜 | `enhance.supernode.minExtra` | 100 | 超级节点最小附加度数 |
| 拓扑倾斜 | `enhance.supernode.maxExtraDegreeMul` | 10000 | 超级节点最大附加度数倍率 |
| 拓扑倾斜 | `enhance.hotmsg.likes` / `replies` / `tags` | 1000 / 50 / 8 | 热点消息的点赞数、回复数、标签数 |
| 拓扑倾斜 | `enhance.smallcomp.count` / `cliqueMax` | 1000 / 5 | 小团块社区数量与单团最大节点数 |
| 拓扑倾斜 | `enhance.fragment.dropKnowsRatio` | 0.1 | 连通性破坏中丢弃 knows 边的比例 |
| 拓扑倾斜 | `enhance.unidir.flipRatio` | 0.05 | 单向化的 knows 边比例 |
| 拓扑倾斜 | `enhance.rmat.nodes` / `edgesPerNode` | 100000 / 8 | R-MAT 子图节点数与平均出度 |
| 属性倾斜 | `enhance.zipf.attrs` / `s` | locationIP,browserUsed / 1.1 | 施加 Zipf 分布的属性及指数 |
| 时间突发 | `enhance.burst.recentDays` / `ratio` | 30 / 0.2 | 突发窗口天数与落入窗口的帖子比例 |
| 时间突发 | `enhance.burst.windowMillis` / `windowCount` | 3600000 / 24 | 突发切片时长（毫秒）与切片数 |
| 时间突发 | `enhance.hotcold.split` / `hotRatio` | true / 0.95 | 冷热分区开关与热点分区占比 |
| 脏数据 | `enhance.dirty.nullContentRatio` | 0.01 | 空内容比例 |
| 脏数据 | `enhance.dirty.emptyContentRatio` | 0.02 | 空字符串内容比例 |
| 脏数据 | `enhance.dirty.selfLoopRatio` | 0.01 | 自环边比例 |
| 脏数据 | `enhance.dirty.dupEdgeRatio` | 0.02 | 重复边比例 |
| 脏数据 | `enhance.dirty.danglingLikeRatio` | 0.01 | 悬挂点赞外键比例 |
| 脏数据 | `enhance.dirty.invalidIpRatio` | 0.03 | 非法 IP 比例 |
| 脏数据 | `enhance.dirty.outOfRangeDateRatio` | 0.005 | 越界时间戳比例 |

#### 2. 清单文件 `manifest.csv`

UTF-8、逗号分隔、首行为表头，一归档一行，共 13 列：

| 列名 | 含义 |
|------|------|
| `dataset` | 数据集标识，如 `SF1000-enhanced-csv` |
| `entity` | 实体名，如 `Comment`；原生 IR 为 `native-ir` |
| `kind` | `dynamic` / `static` / `parquet` |
| `archive` | 归档文件名，如 `Comment.csv.001.tar.zst` |
| `archive_bytes` | 压缩后归档字节数 |
| `archive_sha256` | 归档 SHA-256，与 `SHA256SUMS` 一致 |
| `parts` | 该归档包含的源分片数 |
| `rows` | 记录数；单实体拆多卷时仅首卷填写，其余留空，合计值即该表总记录数 |
| `delimiter` | 字段分隔符，CSV 为 `\|` |
| `header` | 是否含表头，`true` / `false` |
| `encoding` | 字符编码，`UTF-8` |
| `generated_at` | 归档生成时间，ISO 8601 带时区 |
| `generator_commit` | 生成代码 commit，如 `8c34a99d` |

#### 3. 完整性文件

- `SHA256SUMS`：标准 `sha256sum` 格式，行为 `<64 位校验和>  ./<相对包根的路径>`，覆盖包内除自身外的全部文件；工具包目录另有一份独立清单，覆盖范围不含清单自身。
- `03-REPORT/verify-sf1000.log`：17 项结构校验逐项记录，每项一行 `PASS  <校验项及计数值>`，全部通过时末行为 `RESULT: PASS`；任一项失败输出 `FAIL` 行并终止打包。
- `03-REPORT/pack-submission.log`：打包全过程记录，含源数据规模、清洗丢弃计数、逐卷归档耗时与校验和生成结果。
