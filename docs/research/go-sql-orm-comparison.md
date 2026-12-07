# Go 语言主流 SQL 与 ORM 方案深度调研与 Silo 契合度评估

> 核验基准日期：2026-12-07。文中所有版本、维护状态、API 行为、SQLite 兼容性与许可证结论均回溯至官方仓库、官方文档、`pkg.go.dev` 及本仓库（`github.com/woxQAQ/silo`）源码，不采信二手博客推断。

---

## 1. 调研范围与抽象谱系

Go 生态的 SQL 访问方案围绕「由谁掌握 SQL 与 Schema 真相源（Source of Truth）」及「类型检查发生在编译期还是运行期」分化为五个抽象层级：

1. **标准库与轻量扫描映射（SQL-first / 零或极薄封装）**：[`database/sql`](https://pkg.go.dev/database/sql)、[`jmoiron/sqlx`](https://github.com/jmoiron/sqlx)、[`georgysavva/scany/v2`](https://github.com/georgysavva/scany)
2. **SQL-first 代码生成（编译期校验手写 SQL）**：[`sqlc`](https://github.com/sqlc-dev/sqlc)
3. **类型安全 / 动态 Query Builder（Go DSL 拼装 SQL）**：[`Bob`](https://github.com/stephenafamo/bob)、[`Jet`](https://github.com/go-jet/jet)、[`Squirrel`](https://github.com/Masterminds/squirrel)（附 [`goqu`](https://github.com/doug-martin/goqu) 现状核实）
4. **SQL-first / 轻量 ORM（保留 SQL 语义，补齐关联与模型操作）**：[`Bun`](https://github.com/uptrace/bun)、[`SQLBoiler`](https://github.com/aarondl/sqlboiler)
5. **全功能 / Schema-first ORM（以 Go 结构体或图 Schema 为真相源）**：[`GORM`](https://github.com/go-gorm/gorm)（含泛型 API 与 [`gorm.io/gen`](https://github.com/go-gorm/gen)）、[`Ent`](https://github.com/ent/ent)

---

## 2. 总览对比矩阵

| 方案 | 抽象层级 / 心智模型 | 错误暴露阶段 | 动态查询能力 | 原生 `DBTX` / `*sql.Tx` 契合度 | 纯 Go `modernc.org/sqlite` 支持 | 代码生成 | 运行期反射 / 隐式行为 | 核验版本（截至 2026-12） | 维护状态 | 许可证 |
|---|---|---|---|---|---|---|---|---|---|---|
| [`database/sql`](https://pkg.go.dev/database/sql) | 标准库 / SQL-first | 运行期 | 手工拼装（高自由度、易出错） | 基线原生 | 原生直接支持 | 无 | 零反射、零隐式行为 | Go 1.26 标准库（`sql.Null[T]` 自 1.22 引入） | 官方长期维护 | BSD-3-Clause |
| [`sqlx`](https://github.com/jmoiron/sqlx) | 轻量扫描扩展 / SQL-first | 运行期 | 辅助 `sqlx.In`、命名参数 | 中（需包装为 `*sqlx.DB`/`*sqlx.Tx`，或用 `sqlx.ExtContext`） | 原生支持（需注意 driver 名为 `"sqlite"`） | 无 | 有（`reflectx` 映射结构体字段）；无隐式 SQL | `v1.4.0`（2024-04） | 低频维护 / 基本停滞 | MIT |
| [`scany/v2`](https://github.com/georgysavva/scany) | 纯扫描映射库 / SQL-first | 运行期 | 仅负责扫描，可配任意 Builder | **极高**（`sqlscan.Querier` 仅要求 `QueryContext`） | 原生支持 | 无 | 有（`dbscan` 反射映射到结构体）；无隐式 SQL | `v2.1.4`（2025-03） | 稳定低频维护 | MIT |
| [`sqlc`](https://github.com/sqlc-dev/sqlc) | SQL-first 代码生成 | **编译期**（静态解析 SQL + Schema） | **弱**（仅支持 `sqlc.narg`、`sqlc.slice`、条件 `CASE` 等静态模式） | **极高**（生成标准 `DBTX` 接口，直接接受 `*sql.DB`/`*sql.Tx`/自定义包装） | 原生支持（零运行期依赖；生成期 v1.31+ 增强 SQLite 分析） | 必需（CLI / `go tool`） | **零反射、零隐式 SQL** | `v1.31.1`（2026-04） | **高度活跃** | MIT |
| [`Bob`](https://github.com/stephenafamo/bob) | 类型安全 Builder + ORM + SQL 生成（混合） | **编译期**（表/列/方言 Mods + SQL 生成） | **极强**（方言级 `Mods` 组合、CTE、UPSERT、子查询） | 中高（`bob.Executor` 依赖 `scan.Rows`，需用 `bob.NewDB`/`bob.NewTx` 包装） | **一等公民**（`bobgen-sqlite` 默认驱动即 `modernc.org/sqlite`） | 可选（仅用 Builder 无需；ORM/SQL 模式需要） | Builder/ORM 无核心反射；扫描可用生成 Mapper 避免反射 | `v0.51.x`（2026，`v0.x` 演进期） | **高度活跃**（`v0.x` 仍有破坏性变更） | MIT |
| [`Jet`](https://github.com/go-jet/jet) | 类型安全 Query Builder + QRM 映射 | **编译期**（表/列/类型运算符，生成期校验） | **极强**（Go 表达式树组合 CTE、窗口函数、动态 `WHERE`） | **极高**（`qrm.Queryable`/`qrm.Executable` 与 `store.DBTX` 直接兼容） | 运行期完全支持；代码生成期需连接实际 SQLite 库文件 | 必需（读取真实库 Schema 生成） | 有（QRM 结果集映射到嵌套结构体使用反射）；无隐式 SQL | `v2.16.1`（2026-10） | **活跃维护** | Apache-2.0（含 MIT/BSD-3 子组件） |
| [`Squirrel`](https://github.com/Masterminds/squirrel) | 字符串级 Fluent Query Builder | 运行期 | 中强（动态 `WHERE`/`JOIN` 方便，复杂方言特性需裸 SQL） | 高（`ToSql()` 输出 SQL+args，或用 `BaseRunner`） | 原生支持（仅拼 SQL 字符串） | 无 | 极低；无隐式 SQL | `v1.5.4`（2023-03） | **维护模式 / 功能冻结** | MIT |
| [`goqu/v9`](https://github.com/doug-martin/goqu) | Fluent Query Builder + 扫描器 | 运行期 | 强（支持 CTE、UPSERT、多方言） | 中高（`ToSQL()` 可脱离执行层独立使用） | 原生支持（`sqlite3` 方言） | 无 | 结构体插入/扫描使用反射；无隐式 SQL | `v9.27.0`（2026-11） | **未归档，持续发布** | MIT |
| [`Bun`](https://github.com/uptrace/bun) | SQL-first 轻量 ORM | 运行期（表/列名多为字符串/tag） | **强**（原生支持 CTE、UPSERT、批量写入、复杂 `JOIN`） | 中（需 `bun.NewDB(sqldb, dialect)` 与 `bun.IDB` / `bun.Tx`；外部 `*sql.Tx` 无法零摩擦复用） | 原生支持（提供 `sqliteshim` 按 CGO 状态自动回退 `modernc.org/sqlite`） | 无 | 中（反射映射模型与 Relation）；显式 `Relation()` 避免隐式懒加载 | `v1.3.0`（2026-10） | **活跃维护** | BSD-2-Clause |
| [`SQLBoiler`](https://github.com/aarondl/sqlboiler) | Database-first 生成型 ORM | 偏编译期（列常量 + 模型方法，部分 `qm.Where` 仍为字符串） | 中（`qm.QueryMod` 组合，原生方言扩展不如 Bob） | 高（`boil.ContextExecutor` 对齐标准 `database/sql`） | 支持（v4 支持 SQLite3 驱动；模块路径已从 `volatiletech` 迁移至 `aarondl`） | 必需（读实库 Schema） | 低（生成绑定代码）；无隐式懒加载 | `v4.19.x`（2025-05 起仅补丁，v4.20 未发布） | **官方维护模式**（推荐迁往 Bob / sqlc） | BSD-3-Clause |
| [`GORM`](https://github.com/go-gorm/gorm) + [`gen`](https://github.com/go-gorm/gen) | Code-first 全功能 ORM（+ 可选代码生成） | 核心为运行期；`gorm.G[T]`（v1.30+）与 `gorm.io/gen` 补强编译期类型 | 中（链式 `Scopes` 适合常规 CRUD，复杂 CTE/子查询多退回原生 SQL） | 弱（自有 `*gorm.DB`、`ConnPool` 与默认写事务；与外部单写者锁和 `*sql.Tx` 摩擦大） | 官方 `gorm.io/driver/sqlite` 默认依赖 cgo `mattn/go-sqlite3`；纯 Go 需改用第三方 [`glebarez/sqlite`](https://github.com/glebarez/sqlite) | 核心无需；`gen` 需要 | **高**（重反射、钩子回调、默认单写事务、`AutoMigrate` 隐式 DDL、误用易出 N+1） | `gorm v1.31.2`（2026-06）；`gen v0.3.29`（2026-08） | **高度活跃** | MIT |
| [`Ent`](https://github.com/ent/ent) | Schema-first 图模型 ORM | **强编译期**（Schema DSL 生成全套强类型 Predicate / Builder） | 中强（动态 Predicate 组合优雅；CTE/聚合/非实体查询需下探 `sql.Selector`） | 弱（自有 `dialect.Driver` 与 `*ent.Tx`；外部 `*sql.Tx` 需经 `entsql.NewDriver(dialect, entsql.Conn{ExecQuerier: tx})` 包装） | 支持（经 `entsql.OpenDB(dialect.SQLite, sqldb)` 接入 `modernc.org/sqlite`） | **重度依赖**（大量生成代码） | 生成期消除大部分反射；支持 Hooks/Interceptors/Privacy，需警惕 `WithXxx` 预加载与级联查询 | `v0.14.6`（2026-03） | **活跃维护**（Atlas 团队主导） | Apache-2.0 |

---

## 3. 分层深度剖析

### 3.1 Tier 1：标准库与轻量扫描映射

#### 1. `database/sql`（基线）
- **定位与心智模型**：Go 标准库抽象，完全 SQL-first，无模型层。开发者显式掌控连接池、事务边界、Statement 生命周期与列扫描顺序。
- **近年演进**：Go 1.22 引入泛型可空类型 [`sql.Null[T any]`](https://pkg.go.dev/database/sql#Null)（同时实现 `sql.Scanner` 与 `driver.Valuer`），缓解了早期只有 `sql.NullString`/`sql.NullInt64` 而缺少通用可空类型的痛点。
- **优势**：零第三方依赖、零反射、零隐式查询、与所有 SQLite 特性（`PRAGMA`、`VACUUM INTO`、partial index、`CHECK`、自定义 `DBTX`、自定义语句缓存）100% 契合，编译速度最快。
- **短板**：
  - 宽表 `SELECT`/`INSERT` 样板代码繁重，手写 `rows.Scan(&a, &b, ...)` 一旦列顺序或类型错位，只能在运行期触发测试或线上故障；
  - 缺少编译期 SQL 语法与 Schema 校验；
  - 动态查询需手工拼接占位符与参数切片。

#### 2. `jmoiron/sqlx`
- **一手现状**：最新正式 tag 为 [`v1.4.0`](https://github.com/jmoiron/sqlx/releases)（2024-04-23），MIT 许可。2025–2026 年主仓库几乎无新功能开发，社区问题与修复多停留在 PR 或民间 fork 中。
- **核心能力**：嵌入并扩展 `*sql.DB`/`*sql.Tx`，提供 `GetContext`/`SelectContext` 按列名反射映射到结构体（`db` tag）、`NamedExecContext` 命名参数与 `sqlx.In` 切片展开。
- **局限与风险**：
  - 需将 `*sql.DB` 包装为 `*sqlx.DB`（`sqlx.NewDb(db, "sqlite")`），且要求显式传入驱动名以决定绑定占位符（`?` vs `$1`）；若业务层已围绕自定义 `DBTX` + 原生 `*sql.Tx` 抽象，接入 `sqlx` 需要重构事务签名或频繁转换；
  - 默认严格模式会在 SQL 返回结构体未声明的列时报错（需调用 `.Unsafe()` 绕过），但所有列名拼写、类型不匹配问题仍在运行期暴露；
  - 维护停滞使其在新项目中逐渐被 `scany`（纯扫描）或 `sqlc`（编译期生成）取代。

#### 3. `georgysavva/scany/v2`
- **一手现状**：模块路径 [`github.com/georgysavva/scany/v2`](https://pkg.go.dev/github.com/georgysavva/scany/v2)，最新版本 `v2.1.4`（2025-03），MIT 许可。功能聚焦、稳定低频维护。
- **核心能力**：只解决「将 `*sql.Rows` 扫描进 Go 结构体 / 切片 / 基础类型」这一件事，不侵入连接管理或事务生命周期。其 [`sqlscan.Querier`](https://pkg.go.dev/github.com/georgysavva/scany/v2/sqlscan#Querier) 接口仅定义单一方法：
  ```go
  type Querier interface {
      QueryContext(ctx context.Context, query string, args ...interface{}) (*sql.Rows, error)
  }
  ```
  任何满足 `QueryContext` 的 `*sql.DB`、`*sql.Tx` 或自定义 `DBTX` 均可直接传给 `sqlscan.Get` / `sqlscan.Select`。此外还提供原生 `pgx/v5` 适配包 `pgxscan`。
- **优势与局限**：与 `Squirrel`/`goqu` 等纯 Builder 搭配极佳，零隐式事务、零侵入；但依然依赖运行期反射扫描，且不提供 SQL 语法或 Schema 的编译期检查。

---

### 3.2 Tier 2：SQL-first 代码生成

#### 4. `sqlc`（`sqlc-dev/sqlc`）
- **一手现状**：最新版本 [`v1.31.1`](https://docs.sqlc.dev/en/latest/reference/changelog.html)（2026-04-22，其中 `v1.31.0` 发布于 2026-04-19），MIT 许可，社区高度活跃。`v1.31.0` 针对 SQLite 引入了基于 `ncruces/go-sqlite3` 的数据库分析器与 `SELECT *`/`RETURNING *` star-expander 支持，同时新增了 `sqlc parse` 与实验性 `analyzerv2`。
- **心智模型与类型安全**：开发者直接维护 `.sql` Schema（迁移文件）与带 `-- name: Foo :one/:many/:execrows` 注解的查询文件，`sqlc generate` 在编译前静态解析 SQL 与 Schema，生成纯标准库 `database/sql` 代码（零运行期三方依赖）。字段名、列顺序、类型、参数数量错误全部在代码生成或 Go 编译期暴露。
- **事务与连接抽象契合度**：默认生成极简 `DBTX` 接口（`ExecContext`、`PrepareContext`、`QueryContext`、`QueryRowContext`），天然接受 `*sql.DB`、`*sql.Tx` 或自定义连接包装器（如带语句缓存和写锁的 `*store.Database`），无任何连接池接管或隐式事务。
- **SQLite 与复杂 SQL 表现**：
  - 完整支持 SQLite DDL（`CHECK`、partial index、`STRICT` 等）、`ON CONFLICT ... DO UPDATE`（UPSERT）、`UNION ALL`、CTE、子查询、`BLOB`；
  - **已知短板（也是实务中最常遇到的边界）**：
    1. **动态查询能力弱**：[`sqlc.slice`](https://docs.sqlc.dev/en/latest/howto/slices.html) 仅解决 `IN (...)` 变长列表（且因运行期改写 SQL 文本，**无法与 `emit_prepared_queries: true` 共用**）；[`sqlc.narg`](https://docs.sqlc.dev/en/latest/howto/named_parameters.html) 可实现有限的可选过滤（如 `WHERE (sqlc.narg(state) IS NULL OR state = sqlc.narg(state))`），但动态多列 `ORDER BY`、动态投影、任意组合过滤写起来晦涩且可能破坏 SQLite 索引选择；
    2. **SQLite 静态解析器边缘缺陷**：SQLite 弱类型（动态亲和性）使复杂聚合表达式（如 `COALESCE(SUM(...), 0)`）易被推断为 `interface{}`，常需显式 `CAST(... AS INTEGER)`；此外在 `v1.30.0` 等版本中，同一查询混用 `sqlc.arg`/`sqlc.narg` 与位置 `?` 可能导致占位符错号，且不受支持的 AST 节点下可能残留未展开的宏；
    3. **模型映射与字段冗余**：宽表的多个不同 `WHERE` 查询常被迫拆成多条独立 SQL 并重复列清单；生成行结构与领域/API 结构体之间通常仍需一层轻量手工转换。

---

### 3.3 Tier 3：类型安全 / 动态 Query Builder

#### 5. `Bob`（`stephenafamo/bob`）
- **一手现状**：由 SQLBoiler 原核心协作者 Stephen Afam-Osemene 创建，MIT 许可。截至 2026 年仍处于 `v0.x` 快速演进期（已推进至 [`v0.51.x`](https://github.com/stephenafamo/bob/releases)），高度活跃，但官方明确在 `v1` 前允许次版本破坏性变更（例如近期版本已提高最低 Go 版本要求并调整部分驱动集成）。
- **核心架构**：Bob 是分层设计的混合工具集，可按需选取其中一层或全套：
  1. **方言级类型安全 Query Builder**：分别提供 `dialect/psql`、`dialect/mysql`、`dialect/sqlite` 子包，以强类型 `Mod` 组合 CTE、子查询、UPSERT、窗口函数、动态 `WHERE`/`ORDER BY`；
  2. **数据库优先的模型与 Factory 生成器**（[`bobgen-sqlite`](https://bob.stephenafamo.com/docs/code-generation/sqlite) / `psql` / `mysql`）：支持从 SQL 文件或实库生成表定义、模型、关联预加载与测试 Factory。值得注意的是，`bobgen-sqlite` **默认即采用纯 Go `modernc.org/sqlite`**（也支持 `mattn/go-sqlite3`），并据此生成驱动级约束错误匹配常量；
  3. **SQL 文件代码生成（类 sqlc 能力）**：自 `v0.35.0`（2025-05）起支持对 `.sql` 查询文件生成强类型执行代码，填补了纯 ORM/Builder 在手写复杂 SQL 上的空白。
- **事务与连接抽象**：核心执行接口 [`bob.Executor`](https://pkg.go.dev/github.com/stephenafamo/bob#Executor) 嵌入了 [`github.com/stephenafamo/scan`](https://github.com/stephenafamo/scan) 的 `scan.Queryer`，其 `QueryContext` 返回的是抽象接口 `scan.Rows` 而非标准库 `*sql.Rows`。因此无法直接传入自定义 `store.DBTX` 或裸 `*sql.Tx`，需要通过 `bob.NewDB(sqldb)` / `bob.NewTx(sqltx)`（或薄适配层）包装。
- **优缺点总结**：在「类型安全 + 动态 SQL 表达力 + SQLite 纯 Go 支持」三角上综合实力极强，是 SQLBoiler 的正统继任者；主要顾虑在于 `v0.x` API 尚未稳定、心智模型与生成体量显著高于 `sqlc`、依赖树较大。

#### 6. `Jet`（`go-jet/jet/v2`）
- **一手现状**：最新版本 [`v2.16.1`](https://pkg.go.dev/github.com/go-jet/jet/v2)（2026-10-06），Apache-2.0 许可（含 MIT/BSD-3 子组件），持续活跃维护，支持 PostgreSQL、MySQL/MariaDB、CockroachDB 与 SQLite。
- **核心架构**：
  - **强类型 SQL 表达式树**：先用 `jet` CLI 连接真实数据库读取元数据，生成 `table`（列对象带精确类型：`StringColumn`、`IntegerColumn` 等）与 `model` 结构体；随后在 Go 代码中编写接近原生 SQL 语法的表达式（支持 CTE、窗口函数、子查询、UPSERT、复杂动态条件），运算符类型错误在编译期即被捕获；
  - **QRM（Query Result Mapping）**：基于反射将扁平的 `JOIN` 结果自动折叠映射为嵌套结构体/切片，避免 N+1，同时保留单条 SQL 的透明性；
  - **执行接口极简**：[`qrm.Queryable`](https://github.com/go-jet/jet) 与 `qrm.Executable` 仅要求标准 `QueryContext` / `ExecContext`，与 `*sql.DB`、`*sql.Tx` 和自定义 `DBTX` 零摩擦兼容；运行期完全驱动无关，可直接配 `modernc.org/sqlite`。
- **短板**：
  - 代码生成依赖「先建出真实 SQLite 文件再内省」，不如直接解析 `.sql` 文件轻量；
  - QRM 扫描依赖运行期反射且有列别名约定（`table.column`），手写裸 SQL 接入 QRM 略显繁琐；
  - 对于不需要动态拼装的简单静态查询，用 Go DSL 重写 SQL 的代码可读性和 AI 审阅效率通常不如直接读 `.sql` 文件。

#### 7. `Squirrel`（`Masterminds/squirrel`）与 `goqu`（`doug-martin/goqu/v9`）
- **`Masterminds/squirrel`**：最后正式版本为 [`v1.5.4`](https://pkg.go.dev/github.com/Masterminds/squirrel)（2023-03-17），MIT 许可。官方已明确进入**功能冻结 / 维护模式**（仅极偶尔合入关键修复，社区衍生出如 `n-r-w/squirrel` 等 fork）。优点是极简、无代码生成、`ToSql()` 可与任意执行层或 `scany` 组合；缺点是纯字符串拼接、无编译期类型安全、缺少现代 SQL 方言特性（如完整 CTE / UPSERT / `RETURNING` 支持薄弱）。
- **`doug-martin/goqu/v9`**：需特别纠正社区常见误解——截至 2026-12，[`doug-martin/goqu`](https://github.com/doug-martin/goqu) **并未归档**，仍在持续发布版本（最新核验至 [`v9.27.0`](https://pkg.go.dev/github.com/doug-martin/goqu/v9)，2026-11-18，MIT 许可）。相比 Squirrel，goqu 支持多方言（含 `sqlite3`）、CTE、UPSERT、`omitempty`/`omitnil` 结构体标签与内置扫描器，功能更完整；但本质仍是运行期字符串/表达式 Builder，不提供 Schema 级编译期类型校验。

---

### 3.4 Tier 4：SQL-first / 轻量 ORM

#### 8. `Bun`（`uptrace/bun`）
- **一手现状**：由原 `go-pg` 作者团队打造，最新版本 [`v1.3.0`](https://pkg.go.dev/github.com/uptrace/bun)（2026-10-01），BSD-2-Clause 许可，活跃维护。支持 PostgreSQL、MySQL、MSSQL、SQLite、Oracle。
- **核心架构**：
  - 定位为「SQL-first Golang ORM」：API 贴近 SQL 语句结构（`NewSelect`/`NewInsert`/`NewUpdate`/`NewDelete`/`With` CTE/`On("CONFLICT ...")`），通过结构体 `bun` tag 映射表与列，不搞隐式懒加载，关联查询必须显式 `.Relation(...)`；
  - **SQLite 兼容**：提供 [`sqlitedialect`](https://bun.uptrace.dev/guide/drivers.html#sqlite) 与智能垫片 [`sqliteshim`](https://pkg.go.dev/github.com/uptrace/bun/driver/sqliteshim)（当 `CGO_ENABLED=1` 时优先使用 cgo 驱动，在 `CGO_ENABLED=0` 纯 Go 环境下自动回退 `modernc.org/sqlite`），也可直接将已打开的 `*sql.DB` 传给 `bun.NewDB(sqldb, sqlitedialect.New())`；
  - **事务模型**：通过 `bun.IDB` 接口统一 `*bun.DB`、`bun.Tx`（内嵌 `*sql.Tx` + 私有 `db *DB` 指针）和 `bun.Conn`。若底层由外部控制面自己 `db.BeginTx` 持有单写者锁并传递裸 `*sql.Tx`，由于 `bun.Tx` 内部持有未导出字段 `db`，外部无法直接构造 `bun.Tx` 来复用已开启的 `*sql.Tx`，必须让控制面改走 `bun.DB.BeginTx` / `RunInTx`；
  - **局限**：列与条件表达式（如 `.Where("state = ?", ...)`）仍是字符串，字段改名或拼写错误只能在运行期发现；存在反射与模型元数据缓存开销。

#### 9. `SQLBoiler`（`aarondl/sqlboiler` / 原 `volatiletech/sqlboiler`）
- **一手现状（重点核实）**：
  - **仓库与模块路径迁移**：原 `github.com/volatiletech/sqlboiler` 已迁移至原核心作者命名空间 [`github.com/aarondl/sqlboiler`](https://github.com/aarondl/sqlboiler)（v4 模块路径变更为 `github.com/aarondl/sqlboiler/v4`，混用旧路径会触发 Go module path mismatch 错误）；许可证为 BSD-3-Clause；
  - **官方维护模式声明**：SQLBoiler 已正式进入**维护模式（Maintenance Mode）**，不再接受新功能特性，仅接受社区提交的 bug 修复、安全补丁与 Go 版本兼容更新。近期停留在 `v4.19.x` 补丁线（`v4.19.1` 发布于 2025-05，`v4.20.0` 截至 2026 年底仍未打 tag）；
  - **官方迁移指引**：项目 README 明确向新用户推荐两款积极演进的替代品——由 SQLBoiler 协作者打造的继任者 **[`Bob`](https://bob.stephenafamo.com/vs/sqlboiler/)**（面向需要 Database-first ORM + 类型安全动态查询的场景）与 **[`sqlc`](https://github.com/sqlc-dev/sqlc)**（面向纯 SQL-first 代码生成场景）。
- **结论**：2026 年启动的新项目或重构项目不应再新引入 SQLBoiler。

---

### 3.5 Tier 5：全功能 / Schema-first ORM

#### 10. `GORM`（`gorm.io/gorm` + `gorm.io/gen`）
- **一手现状**：Go 生态使用面最广的 Code-first ORM，MIT 许可。核心库最新 [`v1.31.2`](https://pkg.go.dev/gorm.io/gorm)（2026-06-22），官方代码生成器 [`gorm.io/gen`](https://pkg.go.dev/gorm.io/gen) 最新 `v0.3.29`（2026-08-25）。
- **重要演进（2025–2026）**：自 `v1.30.0`（2025 年中）起正式引入 [**Generics API（`gorm.G[T](db)`）**](https://gorm.io/docs/the_generics_api.html)，返回强类型结果与显式 `error`，避免了传统 `*gorm.DB` 链式调用中因实例复用导致的状态污染 bug；配合 `gorm.io/gen` 可生成强类型 DAO 与字段查询表达式。
- **SQLite 兼容陷阱**：官方 [`gorm.io/driver/sqlite`](https://pkg.go.dev/gorm.io/driver/sqlite)（`v1.6.x`）在 `go.mod` 中直接硬依赖 cgo 版 `github.com/mattn/go-sqlite3`，在 `CGO_ENABLED=0` 或纯 Go 构建环境中无法直接使用；若需纯 Go SQLite，必须改用社区维护的第三方 Dialector [`github.com/glebarez/sqlite`](https://github.com/glebarez/sqlite)（`v1.11.x`，基于 `modernc.org/sqlite`）。
- **运行期开销与隐式行为风险**：
  - **默认单写事务**：未开启 `SkipDefaultTransaction: true` 时，GORM 会为每次单条 `Create`/`Update`/`Delete` 自动包一层事务，带来可观开销且容易与外部单写者锁/事务编排冲突；
  - **反射与钩子**：重度依赖反射解析结构体与关联，模型 Hook（`BeforeCreate`/`AfterFind` 等）与软删除（`gorm.DeletedAt`）会引入隐式 SQL 改写；
  - **AutoMigrate 风险**：`AutoMigrate` 适合快速原型，但无法忠实表达 SQLite 复杂的表级 `CHECK` 约束、条件唯一索引与严格迁移审计，生产控制面通常需禁用；
  - **事务与连接隔离**：GORM 自建 `ConnPool` / `PreparedStmtDB` 与 `*gorm.DB` 会话模型，难以直接嵌入外部以 `*sql.Tx` 和自定义 `store.DBTX` 为中心的基础设施。

#### 11. `Ent`（`entgo.io/ent`）
- **一手现状**：最初由 Meta/Facebook 开源，现由 Atlas（Ariga）团队主导维护，最新版本 [`v0.14.6`](https://pkg.go.dev/entgo.io/ent)（2026-03），Apache-2.0 许可，维护活跃。
- **核心架构**：彻底的 Schema-first 图实体框架——开发者用 Go DSL 在 `ent/schema` 中定义节点（Fields）与边（Edges），运行 `go generate` 生成全套强类型客户端、Predicate、嵌套图遍历、Hooks、Interceptors 与 Privacy 规则。
- **SQLite 与高级特性支持**：
  - 通过 [`entsql.OpenDB(dialect.SQLite, sqldb)`](https://entgo.io/docs/sql-integration) 可无缝接入纯 Go `modernc.org/sqlite`（避开默认 `"sqlite3"` 驱动名差异）；
  - 支持通过 `entsql.IndexWhere(...)` 声明 SQLite/PostgreSQL partial index，也可经 `.Modify(func(s *sql.Selector) { ... })` 下探到底层 SQL Builder；
  - 可通过 `entsql.NewDriver(dialect.SQLite, entsql.Conn{ExecQuerier: tx})` 将外部已开启的 `*sql.Tx` 包装为临时的 `*ent.Client`，但每次事务都需构造 driver/client 包装，且绕过了 Ent 的常规事务钩子，并非其惯用路径。
- **工程代价与短板**：
  - **代码生成体量与编译开销大**：每张表都会生成多组 Builder、Predicate、Mutation、Client 文件，实体数量增多后生成代码轻松上万行，显著拖慢增量编译并增大二进制体积；
  - **对非图/聚合型控制面查询笨重**：跨 4 张表的 `UNION ALL` 宿主容量汇总、精细条件 `UPDATE ... WHERE state='importing'`（并校验 `RowsAffected() == 1`）、复杂 `CHECK((state='ready') = (manifest IS NOT NULL))` 等控制面原语在 Ent 中表达远不如纯 SQL 直接，且版本化迁移深度绑定 Atlas 工具链。

---

## 4. 通用 Go 工程场景选型指南

| 业务场景 | 首选方案 | 次选 / 补充方案 | 明确不推荐 | 核心理由 |
|---|---|---|---|---|
| **嵌入式 SQLite 控制面 / Daemon / CLI**（单机强一致、纯 Go 零 CGO、精细状态机与原子更新、最小依赖） | **`sqlc` + 少量原生 `database/sql`**（基础设施 PRAGMA） | **`Bob`（`bobgen-sqlite` + SQL 生成）**（当确实出现大量动态筛选时） | `GORM`、`Ent`、`SQLBoiler` | SQLite 单写者语义、WAL/PRAGMA、条件索引与精细 `RowsAffected` 校验要求零隐式 SQL 与完全可控的事务边界；`sqlc` 零运行期依赖且编译期锁死列类型 |
| **复杂动态查询的业务后端 / 报表 / 多维筛选搜索**（可选条件多、动态排序、复杂 CTE / 窗口函数） | **`Bob`**（若可接受 `v0.x` 演进）或 **`Jet`**（若需稳定 `v2`） | **`Bun`**（偏向简洁直观、可接受运行期检查）或 **`Squirrel`/`goqu` + `scany/v2`** | 纯 `sqlc`（静态 SQL 爆炸） | 静态 `.sql` 难以优雅表达组合爆炸的过滤/排序；类型安全 Builder 可将字段与类型错误留在编译期 |
| **PostgreSQL / MySQL 中大型微服务**（团队协作、多表领域图关系、强权限/审计钩子） | **查询偏复杂：`sqlc`（主）+ `Bob`/`Jet`（动态查询）**；**模型偏图关系：`Ent` + Atlas** | **`Bun`**（偏 SQL 风格团队） | `sqlx`、`Squirrel`、`SQLBoiler` | 中大型服务首要防范重构漏改列与隐式 N+1；`sqlc`/`Ent` 提供最强的编译期重构保障 |
| **快速原型 / 中小型 CRUD 管理后台**（迭代速度优先、表结构频繁变动、常规增删改查） | **`GORM`（`v1.30+` `gorm.G[T]` 泛型 API，必要时配 `gorm.io/gen`）** | **`Bun`**（希望更贴近 SQL、更少魔法） | 手写 `database/sql`、`Jet` | 泛型 API 补齐了 GORM 长期痛点，开发与上手速度最快；但上线前仍应关闭 `AutoMigrate`、显式审阅生成 SQL |

---

## 5. 本仓库（`github.com/woxQAQ/silo`）现状核验与落地评估

### 5.1 仓库持久化层真实状态（源码核验）

经只读核查 [`go.mod`](../../go.mod)、[`tools/go.mod`](../../tools/go.mod)、[`sqlc.yaml`](../../sqlc.yaml)、[`internal/store/`](../../internal/store/)、[`internal/migration/`](../../internal/migration/) 及全部业务查询代码，需先明确一个关键事实：**Silo 当前并非手写 `database/sql` 业务查询，而是已经全面采用 `sqlc v1.30.0` 管理全部业务表 SQL，仅在存储基础设施层保留极少量原生 `database/sql` 调用**。

具体量化特征如下：

1. **零运行期 ORM 依赖与纯 Go 约束**：
   - [`go.mod`](../../go.mod) 基于 Go `1.26.5`，直接依赖共 15 项，数据库驱动为纯 Go [`modernc.org/sqlite v1.62.0`](../../go.mod#L22)，根模块完全不包含任何 ORM 或查询构建器运行期依赖。
   - `sqlc v1.30.0` 通过 Go 1.26 原生 `tool` 指令隔离在 [`tools/go.mod`](../../tools/go.mod#L5-L9) 中，经 `just generate-sql` 与 [`scripts/check-sql.py`](../../scripts/check-sql.py) 保证生成代码与 `.sql` 严格同步。
2. **精细的 SQLite Schema 与基础设施原语**：
   - [`internal/migration/000000_baseline.up.sql`](../../internal/migration/000000_baseline.up.sql) 仅包含 **7 张核心表**（`tenants`、`images`、`image_caches`、`snapshots`、`vms`、`sandboxes`、`idempotency_keys`），大量使用 SQLite 原生防御性约束：跨列 `CHECK((state='ready') = (manifest IS NOT NULL))`、`typeof(...)='integer'` 严格类型检查、**6 个 partial index**（如 `WHERE sandbox_id<>''`、`WHERE purpose='warm'`、`WHERE token_digest<>''`）以及 5 处 `BLOB` 载荷列（JSON/manifest 序列化）。
   - Schema 身份与版本由 [`internal/migration/migration.go`](../../internal/migration/migration.go) 通过 `PRAGMA application_id` + `PRAGMA user_version` 原子校验，不引入外部迁移框架。
   - 原生 `database/sql` 仅用于基础设施操作：[`internal/store/state_linux.go`](../../internal/store/state_linux.go)（`PRAGMA wal_checkpoint(FULL)`、`VACUUM INTO ?`）、[`internal/store/validation.go`](../../internal/store/validation.go)（`PRAGMA quick_check`、`PRAGMA foreign_key_check`）与 [`internal/migration/migration.go`](../../internal/migration/migration.go)。
3. **单写者串行化与透明语句缓存**：
   - [`internal/store/query.go`](../../internal/store/query.go#L12-L40) 定义了 `store.DBTX` 与 `store.TransactionalDB`，与 `sqlc` 生成的 `dbgen.DBTX` 方法签名**完全同构**，零适配直接传入。
   - [`internal/store/statements.go`](../../internal/store/statements.go#L12-L111) 的 `Database` 同时承担两项关键职责：（1）通过 `writeMu` 互斥锁将所有业务写事务统一串行化经 `WriteTx`/`WriteTxIf`/`store.WithWriteTx`，向回调交付标准 `*sql.Tx`；（2）维护上限 256 条的固定读语句缓存（`statements map[string]*sql.Stmt`），对 `QueryContext`/`QueryRowContext` 透明复用已编译语句，同时 WAL 下允许最多 4 个并发读连接。
4. **当前业务查询规模与模式**：
   - 全仓库共有 **62 条命名静态查询**，分布在 3 个包私有的 `internal/dbgen` 中，总生成代码 **1,994 行**：
     - [`internal/tenant/queries.sql`](../../internal/tenant/queries.sql)：4 条（含跨 `sandboxes`/`vms`/`snapshots` 的标量子查询配额聚合 `GetUsage`、UPSERT `PutTenant`）；
     - [`internal/image/queries.sql`](../../internal/image/queries.sql)：11 条（含状态机条件更新 `PublishImage`、`MarkImageDeleting`、UPSERT `UpsertCache`）；
     - [`internal/sandbox/queries.sql`](../../internal/sandbox/queries.sql)：47 条（含 `ClaimWarmVM` 原子抢占、乐观锁 `UpdateSandboxSettings ... WHERE id=? AND config_revision=?`、跨 4 表 `UNION ALL` 宿主容量聚合 `HostUsage`、`idempotency_keys` 幂等状态机）。
   - 所有条件写入均配合 [`store.RequireOne`](../../internal/store/query.go#L24-L32) 强校验影响行数恰好为 1。

### 5.2 当前 `sqlc` 架构中已暴露的真实痛点

尽管整体契合度极高，源码核查也暴露出 4 个具体痛点：

1. **`sqlc v1.30.0` SQLite 解析与占位符边缘缺陷**：[`scripts/check-sql.py`](../../scripts/check-sql.py#L39-L66) 专门编写了正则守卫，用于规避 `v1.30.0` 在混用 `sqlc.arg/narg` 与 `?` 占位符时的错号 bug，以及未展开宏遗留在非支持 AST 节点的问题。
2. **SQLite 聚合表达式类型推断偏弱**：[`internal/tenant/queries.sql`](../../internal/tenant/queries.sql#L15-L24) 的 `GetUsage` 与 [`internal/sandbox/queries.sql`](../../internal/sandbox/queries.sql#L230-L244) 的 `HostUsage` 必须显式包裹 `CAST(COALESCE(SUM(...), 0) AS INTEGER)`，否则 `sqlc` 无法稳定推导为 `int64`。
3. **宽表静态查询的列清单重复**：`sandboxes`（18 列）、`vms`（24 列）、`snapshots`（11 列）因不同筛选条件拆出多条 `SELECT`（如 `ListSandboxes` / `ListTenantSandboxes` / `ListSandboxesByState`，以及 `vms` 的 6 条同类查询），每次加减列需同步修改多处列清单与 `Insert*` 语句（[`internal/sandbox/queries.sql`](../../internal/sandbox/queries.sql#L10-L186)）。
4. **持久行结构到领域对象的映射代码**：`dbgen.Vm`/`dbgen.Sandbox`/`dbgen.Snapshot` 与 `VMRecord`/`types.Sandbox` 之间仍需手工处理 `BLOB` JSON 反序列化、RFC3339 时间解析与枚举字段映射（如 [`internal/sandbox/models.go`](../../internal/sandbox/models.go)、[`internal/sandbox/catalog.go`](../../internal/sandbox/catalog.go)）。需要指出的是，这在控制面架构中并非纯缺点——它明确隔离了 SQLite 存储布局与对外 API/宿主执行契约。

### 5.3 Silo 候选方案落地对比

| 备选路线 | 相对当前（`sqlc`）的收益 | 改造成本与破坏性影响 | 对 Silo 核心约束的契合度 | 结论 |
|---|---|---|---|---|
| **维持现状（`sqlc` + 局部微调）** | 保留零运行期依赖、编译期 SQL/Schema 校验、与 `store.DBTX` / `writeMu` / `statements` 缓存 100% 兼容、AI 与人工审阅 SQL 直观；可低成本升级至 `sqlc v1.31.1` | 极低（仅工具链小版本升级与少量 SQL 清理） | **最高** | **强烈推荐（继续沿用）** |
| **退回手写 `database/sql`（或 + `scany/v2`）** | 移除 `sqlc` 生成步骤与 `check-sql.py`；若配 `scany/v2` 可减少部分 `Scan` 样板 | 高（需手写 62 条查询的扫描与参数绑定）；失去编译期列顺序/类型/Schema 校验，24 列 `vms` 表极易引入运行期扫描错位 | 中高（基础设施兼容，但安全网显著退化） | **不推荐**（明显倒退） |
| **迁移至 `Bob`** | 获得极强的类型安全动态查询组合能力；`bobgen-sqlite` 原生支持 `modernc.org/sqlite`；可消除宽表多变体 `SELECT` 的列清单重复 | **中高**：引入较大运行期依赖树；`bob.Executor` 要求 `scan.Rows`，需为 `store.Database` 和 `*sql.Tx` 增加适配层，且需谨慎核验与 `maxReadStatements` 缓存的交互；`v0.x` 存在 API 破坏性升级风险 | 中（动态查询能力目前 Silo 几乎用不上，62 条全是确定性静态查询） | **暂不引入**（仅当未来出现多维动态筛选 API 时再局部评估） |
| **迁移至 `Bun`** | 减少静态查询变体数量，保留较直观的 SQL 风格与 CTE/UPSERT 支持 | **高**：引入运行期反射与新依赖；丧失编译期列名/条件校验；`bun.Tx` 无法直接零成本复用 `store.WithWriteTx` 交付的裸 `*sql.Tx`，被迫重构 `internal/store` 事务抽象 | 低中（破坏现有 `store.DBTX` + 单写者 `*sql.Tx` 边界） | **不推荐** |
| **迁移至 `GORM` 或 `Ent`** | 常规 CRUD 代码略短；`Ent` 可提供强类型图查询与 Hooks | **极高**：`GORM` 官方 SQLite 驱动硬绑 cgo `mattn/go-sqlite3`（纯 Go 需依赖第三方 `glebarez/sqlite`），且重反射、默认事务与隐式行为与 Silo 严格审计和单写者模型冲突；`Ent` 代码生成膨胀严重、编译变慢、难以自然表达 `UNION ALL` 容量聚合与精细 `RowsAffected` 状态机流转 | **极低**（违背最小架构、纯 Go 最小依赖与零隐式行为原则） | **明确排除** |

### 5.4 对 Silo 的可执行建议

1. **保持 `sqlc` 作为唯一业务持久化方案，不引入运行期 ORM**：Silo 的核心诉求是「单宿主嵌入式 SQLite、纯 Go 零 CGO、严格状态机原子转换、单写者串行化、透明读语句缓存、极简依赖」。当前 `sqlc` + `internal/dbgen` 包私有隔离 + `store.DBTX`/`WithWriteTx` 已经是 Go 生态中与该架构契合度最高的组合。
2. **择机评估升级 `tools/go.mod` 中的 `sqlc`（`v1.30.0` → `v1.31.1`）**：核验 `v1.31.0+` 新增的 SQLite 数据库分析器与 `SELECT *` star-expander 在 Silo 7 张表与 62 条查询上的表现——若生成结果稳定，可显著缓解宽表（`sandboxes`/`vms`/`snapshots`）多条查询重复维护列清单的痛点，并复测 [`scripts/check-sql.py`](../../scripts/check-sql.py) 中针对 `v1.30.0` 的规避规则是否仍需保留。
3. **警惕 `Database` 读语句缓存边界**：当前 [`internal/store/statements.go`](../../internal/store/statements.go#L21) 缓存上限为 `256` 条静态 SQL 字符串。只要业务查询保持 `sqlc` 静态 SQL（目前 62 条，远低于 256），该缓存即可持续命中；若未来个别查询引入 `sqlc.slice`（运行期按切片长度动态生成不同 SQL 文本）或动态 Builder，**切勿让变长 SQL 冲刷 256 条固定缓存槽位**，应为动态查询提供绕过语句缓存的显式通道。
4. **如果未来出现复杂动态筛选 API**：优先在单个查询点采用「受控的静态 `sqlc.narg` 过滤」或仅在该读取路径局部引入无侵入的 `scany/v2` + 轻量手写条件构造，而不要为了 1–2 个列表筛选接口把整个控制面迁移到重型 ORM。

---

## 6. 一手参考来源

- **Go 标准库 `database/sql`**：[pkg.go.dev/database/sql](https://pkg.go.dev/database/sql)（含 `sql.Null[T]`）
- **`jmoiron/sqlx`**：[github.com/jmoiron/sqlx](https://github.com/jmoiron/sqlx)、[Releases (`v1.4.0`)](https://github.com/jmoiron/sqlx/releases)
- **`georgysavva/scany/v2`**：[github.com/georgysavva/scany](https://github.com/georgysavva/scany)、[pkg.go.dev/github.com/georgysavva/scany/v2/sqlscan](https://pkg.go.dev/github.com/georgysavva/scany/v2/sqlscan)
- **`sqlc` (`sqlc-dev/sqlc`)**：[github.com/sqlc-dev/sqlc](https://github.com/sqlc-dev/sqlc)、[Changelog (`v1.31.1`)](https://docs.sqlc.dev/en/latest/reference/changelog.html)、[Slices & Named Parameters Docs](https://docs.sqlc.dev/en/latest/howto/slices.html)
- **`Bob` (`stephenafamo/bob`)**：[github.com/stephenafamo/bob](https://github.com/stephenafamo/bob)、[Releases](https://github.com/stephenafamo/bob/releases)、[SQLite Code Generation](https://bob.stephenafamo.com/docs/code-generation/sqlite)、[pkg.go.dev/github.com/stephenafamo/bob](https://pkg.go.dev/github.com/stephenafamo/bob)、[Bob vs SQLBoiler](https://bob.stephenafamo.com/vs/sqlboiler/)
- **`Jet` (`go-jet/jet`)**：[github.com/go-jet/jet](https://github.com/go-jet/jet)、[pkg.go.dev/github.com/go-jet/jet/v2](https://pkg.go.dev/github.com/go-jet/jet/v2)
- **`Squirrel` (`Masterminds/squirrel`)**：[github.com/Masterminds/squirrel](https://github.com/Masterminds/squirrel)、[pkg.go.dev/github.com/Masterminds/squirrel](https://pkg.go.dev/github.com/Masterminds/squirrel)
- **`goqu` (`doug-martin/goqu`)**：[github.com/doug-martin/goqu](https://github.com/doug-martin/goqu)、[pkg.go.dev/github.com/doug-martin/goqu/v9](https://pkg.go.dev/github.com/doug-martin/goqu/v9)
- **`Bun` (`uptrace/bun`)**：[github.com/uptrace/bun](https://github.com/uptrace/bun)、[pkg.go.dev/github.com/uptrace/bun](https://pkg.go.dev/github.com/uptrace/bun)、[SQLite Driver & `sqliteshim`](https://bun.uptrace.dev/guide/drivers.html#sqlite)
- **`SQLBoiler` (`aarondl/sqlboiler`)**：[github.com/aarondl/sqlboiler](https://github.com/aarondl/sqlboiler)、[Releases](https://github.com/aarondl/sqlboiler/releases)
- **`GORM` & `GORM Gen`**：[github.com/go-gorm/gorm](https://github.com/go-gorm/gorm)、[pkg.go.dev/gorm.io/gorm](https://pkg.go.dev/gorm.io/gorm)、[GORM Generics API](https://gorm.io/docs/the_generics_api.html)、[pkg.go.dev/gorm.io/gen](https://pkg.go.dev/gorm.io/gen)、[pkg.go.dev/gorm.io/driver/sqlite](https://pkg.go.dev/gorm.io/driver/sqlite)、[github.com/glebarez/sqlite](https://github.com/glebarez/sqlite)
- **`Ent` (`entgo.io/ent`)**：[github.com/ent/ent](https://github.com/ent/ent)、[pkg.go.dev/entgo.io/ent](https://pkg.go.dev/entgo.io/ent)、[SQL Integration (`entsql.OpenDB` / `NewDriver`)](https://entgo.io/docs/sql-integration)、[Partial Indexes (`entsql.IndexWhere`)](https://entgo.io/docs/schema-indexes)
- **本仓库源码核验**：[`go.mod`](../../go.mod)、[`tools/go.mod`](../../tools/go.mod)、[`sqlc.yaml`](../../sqlc.yaml)、[`internal/store/query.go`](../../internal/store/query.go)、[`internal/store/statements.go`](../../internal/store/statements.go)、[`internal/store/state_linux.go`](../../internal/store/state_linux.go)、[`internal/migration/000000_baseline.up.sql`](../../internal/migration/000000_baseline.up.sql)、[`internal/migration/migration.go`](../../internal/migration/migration.go)、[`internal/tenant/queries.sql`](../../internal/tenant/queries.sql)、[`internal/image/queries.sql`](../../internal/image/queries.sql)、[`internal/sandbox/queries.sql`](../../internal/sandbox/queries.sql)、[`scripts/check-sql.py`](../../scripts/check-sql.py)
