use std::collections::{HashMap, HashSet};

use daft_catalog::{Identifier, TableSource};
use daft_core::prelude::Schema;
use daft_logical_plan::{LogicalPlanBuilder, LogicalPlanRef};
use sqlparser::ast;

use crate::{
    ParsedStatement, ResolvedSources, SQLPlanner, error::SQLPlannerResult, invalid_operation_err,
    schema::sql_dtype_to_dtype, unsupported_sql_err,
};

/// Top-level planning structure
#[derive(Clone)]
#[cfg_attr(debug_assertions, derive(Debug))]
pub enum Statement {
    /// select .. from
    Select(Select),
    /// set a session variable
    Set(Set),
    /// list tables in a catalog
    ShowTables(ShowTables),
    /// use a catalog and optional namespace
    Use(Use),
    /// create table
    CreateTable(CreateTable),
    CreateView {
        name: String,
        query: Select,
        replace: bool,
    },
    Insert {
        name: Identifier,
        query: LogicalPlanBuilder,
        columns: Vec<String>,
    },
    /// create a materialized view
    CreateMaterializedView(CreateMaterializedView),
    /// REFRESH MATERIALIZED VIEW <name> [FULL]
    RefreshMaterializedView { name: Identifier, full: bool },
    /// DROP MATERIALIZED VIEW [IF EXISTS] <name>, ...
    DropMaterializedView {
        names: Vec<Identifier>,
        if_exists: bool,
    },
    /// ALTER MATERIALIZED VIEW <name> SET <option> = <value>, ...
    AlterMaterializedView {
        name: Identifier,
        settings: MaterializedViewSettings,
    },
}

/// SELECT ...
pub type Select = LogicalPlanRef;

/// SET <option> [TO] <value>
#[derive(Clone)]
#[cfg_attr(debug_assertions, derive(Debug))]
pub struct Set {
    pub option: String,
    pub value: String,
}

/// SHOW TABLES [ {FROM|IN} <catalog>[.<namespace>] ] [ LIKE <pattern> ]
/// SHOW MATERIALIZED VIEWS [ {FROM|IN} <catalog>[.<namespace>] ] [ LIKE <pattern> ]
#[derive(Clone)]
#[cfg_attr(debug_assertions, derive(Debug))]
pub struct ShowTables {
    pub catalog: Option<String>,
    pub pattern: Option<String>,
    pub use_current_namespace: bool,
    /// List only the materialized views, with their definitions.
    pub materialized_views: bool,
}

/// CREATE MATERIALIZED VIEW [IF NOT EXISTS] <name> [WITH (<option> = <value>, ...)] AS <query>
#[derive(Clone)]
#[cfg_attr(debug_assertions, derive(Debug))]
pub struct CreateMaterializedView {
    pub name: Identifier,
    pub if_not_exists: bool,
    pub query: MaterializedViewQuery,
    pub settings: MaterializedViewSettings,
}

/// The settings a statement gives for a materialized view. `None` leaves a setting as it is.
#[derive(Clone, Default, PartialEq, Eq)]
#[cfg_attr(debug_assertions, derive(Debug))]
pub struct MaterializedViewSettings {
    /// Set only on CREATE. Switching generations requires an explicit rebuild.
    pub incremental_key: Option<String>,
    /// Whether `refresh_materialized_views` refreshes the view when it is due.
    pub auto_refresh_enabled: Option<bool>,
    /// The shortest time between two scheduled refreshes.
    pub auto_refresh_interval_seconds: Option<u64>,
}

impl MaterializedViewSettings {
    pub fn is_empty(&self) -> bool {
        *self == Self::default()
    }

    /// Reads `<option> = <value>` pairs, as written after WITH or SET.
    pub(crate) fn parse(options: &[ast::SqlOption], creating: bool) -> SQLPlannerResult<Self> {
        let mut settings = Self::default();
        for option in options {
            let ast::SqlOption::KeyValue {
                key,
                value: ast::Expr::Value(value),
            } = option
            else {
                unsupported_sql_err!(
                    "Expected <option> = <value> for a materialized view, found {option}"
                );
            };
            let name = key.value.to_ascii_lowercase();
            let repeated = match (name.as_str(), &value.value) {
                ("incremental_key", ast::Value::SingleQuotedString(key))
                    if creating && !key.is_empty() =>
                {
                    settings.incremental_key.replace(key.clone()).is_some()
                }
                ("incremental_key", _) if creating => unsupported_sql_err!(
                    "MATERIALIZED VIEW incremental_key needs a nonempty quoted column name"
                ),
                ("auto_refresh_enabled", ast::Value::Boolean(enabled)) => {
                    settings.auto_refresh_enabled.replace(*enabled).is_some()
                }
                ("auto_refresh_enabled", _) => {
                    invalid_operation_err!(
                        "auto_refresh_enabled must be true or false, found {value}"
                    )
                }
                ("auto_refresh_interval_seconds", ast::Value::Number(seconds, _)) => {
                    let Ok(seconds) = seconds.parse::<u64>() else {
                        invalid_operation_err!(
                            "auto_refresh_interval_seconds must be a whole number of seconds, zero or more, found {seconds}"
                        );
                    };
                    settings
                        .auto_refresh_interval_seconds
                        .replace(seconds)
                        .is_some()
                }
                ("auto_refresh_interval_seconds", _) => invalid_operation_err!(
                    "auto_refresh_interval_seconds must be a whole number of seconds, zero or more, found {value}"
                ),
                _ => {
                    unsupported_sql_err!("MATERIALIZED VIEW has no option {key} in this statement")
                }
            };
            if repeated {
                invalid_operation_err!("Materialized view option {name} is given more than once");
            }
        }
        Ok(settings)
    }
}

/// A materialized view's query, planned for one run.
#[derive(Clone)]
#[cfg_attr(debug_assertions, derive(Debug))]
pub struct MaterializedViewQuery {
    /// The query as sqlparser prints it. This text is what the view stores.
    pub text: String,
    pub plan: Select,
    /// Catalog tables the query read, by alias-qualified name, with their versions.
    pub sources: std::collections::BTreeMap<String, Option<String>>,
    /// Those tables as the query read them, by the same names.
    pub read: HashMap<String, daft_catalog::TableRef>,
    pub locations: Vec<daft_session::TableLocation>,
}

/// USE <catalog> [. <namespace>]
#[derive(Clone)]
#[cfg_attr(debug_assertions, derive(Debug))]
pub struct Use {
    pub catalog: String,
    pub namespace: Option<Identifier>,
}

/// CREATE TABLE [IF NOT EXISTS] <name> (<columns>) | AS <query>
#[derive(Clone)]
#[cfg_attr(debug_assertions, derive(Debug))]
pub struct CreateTable {
    pub name: Identifier,
    pub source: TableSource,
    pub temporary: bool,
    pub if_not_exists: bool,
}

/// Daft-SQL statement planning.
impl SQLPlanner<'_> {
    /// Generates a logical plan for an ast statement.
    pub(crate) fn plan_statement(
        &mut self,
        statement: &ast::Statement,
    ) -> SQLPlannerResult<Statement> {
        match statement {
            ast::Statement::Query(query) => self.plan_select(query).map(Statement::Select),
            ast::Statement::Explain {
                describe_alias,
                analyze,
                verbose,
                statement,
                format,
                query_plan: _,
                estimate: _,
                options: _,
            } => self.plan_describe(describe_alias, *analyze, *verbose, statement, *format),
            ast::Statement::ExplainTable {
                describe_alias,
                hive_format,
                has_table_keyword,
                table_name,
            } => self.plan_describe_table(
                describe_alias,
                *hive_format,
                *has_table_keyword,
                table_name,
            ),
            ast::Statement::Set(_) => unsupported_sql_err!("SET statement"),
            ast::Statement::ShowTables {
                extended,
                full,
                show_options,
                terse: _,
                history: _,
                external: _,
            } => self.plan_show_tables(*extended, *full, show_options, false),
            ast::Statement::ShowViews {
                terse,
                materialized: true,
                show_options,
            } => self.plan_show_tables(false, *terse, show_options, true),
            ast::Statement::CreateView {
                materialized: true, ..
            } => self.plan_create_materialized_view(statement),
            ast::Statement::Drop {
                object_type: ast::ObjectType::MaterializedView,
                if_exists,
                names,
                cascade: false,
                restrict: false,
                purge: false,
                temporary: false,
                table: None,
            } => Ok(Statement::DropMaterializedView {
                names: names
                    .iter()
                    .map(|name| self.normalize(name))
                    .collect::<SQLPlannerResult<_>>()?,
                if_exists: *if_exists,
            }),
            ast::Statement::Use(use_) => self.plan_use(use_),
            ast::Statement::CreateTable(create_table) => self.plan_create_table(create_table),
            ast::Statement::CreateView {
                name,
                query,
                or_replace,
                columns,
                cluster_by,
                or_alter: false,
                materialized: false,
                secure: false,
                options: ast::CreateTableOptions::None,
                comment: None,
                with_no_schema_binding: false,
                if_not_exists: false,
                to: None,
                params: None,
                ..
            } if columns.is_empty() && cluster_by.is_empty() => {
                let name = self.normalize(name)?;
                if name.has_qualifier() {
                    unsupported_sql_err!("Session views require an unqualified name");
                }
                Ok(Statement::CreateView {
                    name: name.name().to_string(),
                    query: self.plan_select(query)?,
                    replace: *or_replace,
                })
            }
            ast::Statement::Insert(insert) => self.plan_insert(insert),
            other => unsupported_sql_err!("unsupported statement, {}", other),
        }
    }

    /// SELECT ...
    fn plan_select(&mut self, query: &ast::Query) -> SQLPlannerResult<Select> {
        Ok(self.plan_query(query)?.build())
    }

    /// DESCRIBE <statement>
    fn plan_describe(
        &mut self,
        describe_alias: &ast::DescribeAlias,
        analyze: bool,
        verbose: bool,
        statement: &ast::Statement,
        format: Option<ast::AnalyzeFormatKind>,
    ) -> SQLPlannerResult<Statement> {
        // err on `DESC | EXPLAIN`
        if *describe_alias != ast::DescribeAlias::Describe {
            unsupported_sql_err!(
                "{} statement is not supported, did you mean DESCRIBE?",
                describe_alias
            )
        }
        // err on DESCRIBE ( options.. )
        if analyze || verbose || format.is_some() {
            unsupported_sql_err!("DESCRIBE ( options.. ) is not supported")
        }
        // plan statement and .describe()
        if let ast::Statement::Query(query) = statement {
            let select = self.plan_select(query)?;
            let describe = LogicalPlanBuilder::from(select).describe()?;
            Ok(Statement::Select(describe.build()))
        } else {
            unsupported_sql_err!("DESCRIBE currently only supports SELECT statements")
        }
    }

    /// DESCRIBE <table>
    fn plan_describe_table(
        &self,
        describe_alias: &ast::DescribeAlias,
        hive_format: Option<ast::HiveDescribeFormat>,
        has_table_keyword: bool,
        table_name: &ast::ObjectName,
    ) -> SQLPlannerResult<Statement> {
        // err on `DESC | EXPLAIN`
        if *describe_alias != ast::DescribeAlias::Describe {
            unsupported_sql_err!(
                "{} statement is not supported, did you mean DESCRIBE?",
                describe_alias
            )
        }
        // err on `DESCRIBE [FORMATTED|EXTENDED]`
        if let Some(hive_format) = hive_format {
            unsupported_sql_err!("DESCRIBE modifier '{}' is not supported", hive_format)
        }
        // err on `DESCRIBE TABLE`
        if has_table_keyword {
            unsupported_sql_err!("DESCRIBE TABLE is not supported, did you mean DESCRIBE?")
        }
        // resolve table and .describe()
        let table = self.plan_relation_table(table_name)?;
        let describe = table.describe()?;
        Ok(Statement::Select(describe.build()))
    }

    #[allow(dead_code)]
    fn plan_set(&self, _: &ast::SetConfigValue) -> SQLPlannerResult<Statement> {
        unsupported_sql_err!("SET statement is not yet supported.")
    }

    fn plan_show_tables(
        &self,
        extended: bool,
        full: bool,
        show_options: &ast::ShowStatementOptions,
        materialized_views: bool,
    ) -> SQLPlannerResult<Statement> {
        if extended {
            unsupported_sql_err!("SHOW EXTENDED is not supported.")
        }
        if full {
            unsupported_sql_err!("SHOW FULL is not supported.")
        }
        let (catalog, namespace) = self.show_tables_location(show_options)?;
        let pattern = Self::show_tables_pattern(show_options)?;
        let qualified_pattern = match (namespace, pattern) {
            (Some(namespace), Some(pattern)) => Some(format!("{}.{}", namespace, pattern)),
            (Some(namespace), None) => Some(format!("{}.%", namespace)),
            (None, pattern) => pattern,
        };
        Ok(Statement::ShowTables(ShowTables {
            catalog,
            pattern: qualified_pattern,
            use_current_namespace: show_options.show_in.is_none(),
            materialized_views,
        }))
    }

    fn show_tables_location(
        &self,
        show_options: &ast::ShowStatementOptions,
    ) -> SQLPlannerResult<(Option<String>, Option<Identifier>)> {
        let Some(show_in) = show_options.show_in.as_ref() else {
            return Ok((None, None));
        };

        let name_parts = if let Some(parent_name) = &show_in.parent_name {
            parent_name
                .0
                .iter()
                .map(Self::object_name_part_to_string)
                .collect::<SQLPlannerResult<Vec<_>>>()?
        } else {
            vec![]
        };

        match (show_in.parent_type.as_ref(), name_parts.as_slice()) {
            // Unqualified: SHOW TABLES IN <catalog>[.<namespace>...]
            (None, [first, rest @ ..]) => {
                let namespace = if rest.is_empty() {
                    None
                } else {
                    Some(Identifier::try_new(rest.iter().cloned())?)
                };
                Ok((Some(first.clone()), namespace))
            }
            (None, []) => Ok((None, None)),

            // Typed: SHOW TABLES IN DATABASE <database>
            (Some(ast::ShowStatementInParentType::Database), [database]) => {
                Ok((Some(database.clone()), None))
            }
            (Some(ast::ShowStatementInParentType::Database), []) => Ok((None, None)),
            (Some(ast::ShowStatementInParentType::Database), _) => unsupported_sql_err!(
                "SHOW TABLES IN DATABASE expects a single name, e.g. `IN DATABASE mycatalog`"
            ),

            // Typed: SHOW TABLES IN SCHEMA <schema> or <database>.<schema>[.<subschema>...]
            (Some(ast::ShowStatementInParentType::Schema), [schema]) => {
                Ok((None, Some(Identifier::try_new([schema.clone()])?)))
            }
            (Some(ast::ShowStatementInParentType::Schema), [database, rest @ ..]) => {
                let namespace = Identifier::try_new(rest.iter().cloned())?;
                Ok((Some(database.clone()), Some(namespace)))
            }
            (Some(ast::ShowStatementInParentType::Schema), []) => {
                let current_namespace = self.session().current_namespace()?;
                let namespace = current_namespace.map(Identifier::try_new).transpose()?;
                Ok((None, namespace))
            }

            // Not meaningful for SHOW TABLES in Daft-SQL currently.
            (Some(ast::ShowStatementInParentType::Account), []) => Ok((None, None)),
            (Some(ast::ShowStatementInParentType::Account), _) => {
                unsupported_sql_err!("SHOW TABLES IN ACCOUNT is not supported.")
            }
            (Some(ast::ShowStatementInParentType::Table), _) => {
                unsupported_sql_err!("SHOW TABLES IN TABLE is not supported.")
            }
            (Some(ast::ShowStatementInParentType::View), _) => {
                unsupported_sql_err!("SHOW TABLES IN VIEW is not supported.")
            }
        }
    }

    fn show_tables_pattern(
        show_options: &ast::ShowStatementOptions,
    ) -> SQLPlannerResult<Option<String>> {
        let Some(position) = &show_options.filter_position else {
            return Ok(None);
        };

        let filter = match position {
            ast::ShowStatementFilterPosition::Infix(f)
            | ast::ShowStatementFilterPosition::Suffix(f) => f,
        };

        let pattern = match filter {
            ast::ShowStatementFilter::Like(pattern) => Some(pattern.clone()),
            ast::ShowStatementFilter::Where(_) => {
                unsupported_sql_err!("SHOW TABLES WHERE is not supported.");
            }
            ast::ShowStatementFilter::ILike(_) => {
                unsupported_sql_err!("SHOW TABLES ILIKE is not supported.");
            }
            ast::ShowStatementFilter::NoKeyword(_) => {
                unsupported_sql_err!("SHOW TABLES NO KEYWORD is not supported.");
            }
        };

        Ok(pattern)
    }

    fn object_name_part_to_string(part: &ast::ObjectNamePart) -> SQLPlannerResult<String> {
        match part {
            ast::ObjectNamePart::Identifier(ident) => {
                if ident.quote_style == Some('\'') {
                    unsupported_sql_err!("Expected identifier, but received a string: {ident}");
                }
                Ok(ident.value.clone())
            }
            ast::ObjectNamePart::Function(func) => Ok(func.name.value.clone()),
        }
    }

    /// CREATE MATERIALIZED VIEW [IF NOT EXISTS] <name> [WITH (<options>)] AS <query>
    fn plan_create_materialized_view(
        &mut self,
        statement: &ast::Statement,
    ) -> SQLPlannerResult<Statement> {
        let ast::Statement::CreateView {
            name,
            query,
            if_not_exists,
            columns,
            cluster_by,
            or_alter: false,
            or_replace: false,
            materialized: true,
            secure: false,
            options,
            comment: None,
            with_no_schema_binding: false,
            temporary: false,
            to: None,
            params: None,
            ..
        } = statement
        else {
            unsupported_sql_err!(
                "Expected CREATE MATERIALIZED VIEW [IF NOT EXISTS] <name> [WITH (<options>)] AS <query>. OR REPLACE, TEMPORARY and other clauses are not supported"
            );
        };
        if !columns.is_empty() || !cluster_by.is_empty() {
            unsupported_sql_err!("CREATE MATERIALIZED VIEW does not support a column list");
        }
        let settings = match options {
            ast::CreateTableOptions::None => MaterializedViewSettings::default(),
            ast::CreateTableOptions::With(options) => {
                MaterializedViewSettings::parse(options, true)?
            }
            _ => unsupported_sql_err!(
                "CREATE MATERIALIZED VIEW takes its options as WITH (<option> = <value>, ...)"
            ),
        };
        Ok(Statement::CreateMaterializedView(CreateMaterializedView {
            name: self.normalize(name)?,
            if_not_exists: *if_not_exists,
            query: self.plan_materialized_view_query(&query.to_string(), HashMap::new())?,
            settings,
        }))
    }

    /// Plans a materialized view's query from its stored text, recording what it reads.
    ///
    /// CREATE plans the text it is about to store, so a refresh plans the same thing.
    /// `held` is the catalog tables the caller already loaded, by alias-qualified name:
    /// the query reads those instead of loading them again.
    pub(crate) fn plan_materialized_view_query(
        &mut self,
        text: &str,
        held: HashMap<String, daft_catalog::TableRef>,
    ) -> SQLPlannerResult<MaterializedViewQuery> {
        let mut statements = Self::parse_statements(text)?;
        let query = match (statements.pop(), statements.is_empty()) {
            (Some(ParsedStatement::Sql(statement)), true) => match *statement {
                ast::Statement::Query(query) => query,
                _ => invalid_operation_err!("A materialized view's definition must be a query"),
            },
            _ => invalid_operation_err!("A materialized view's definition must be one query"),
        };
        self.record_sources(held);
        let plan = self.plan_select(&query);
        let ResolvedSources {
            tables,
            read,
            locations,
            session_only,
        } = self.take_sources();
        let plan = plan?;
        if !session_only.is_empty() {
            invalid_operation_err!(
                "A materialized view can read only catalog tables, because a refresh in another session must find them. Not in a catalog: {}",
                session_only.join(", ")
            );
        }
        Ok(MaterializedViewQuery {
            text: text.to_string(),
            plan,
            sources: tables,
            read,
            locations,
        })
    }

    /// CREATE TABLE [IF NOT EXISTS] <name> (<columns>) | AS <query>
    fn plan_create_table(
        &mut self,
        create_table: &ast::CreateTable,
    ) -> SQLPlannerResult<Statement> {
        // Reject unsupported flags and features.
        if create_table.or_replace {
            unsupported_sql_err!("CREATE OR REPLACE TABLE is not supported");
        }
        if create_table.temporary && create_table.query.is_none() {
            unsupported_sql_err!("CREATE TEMP TABLE requires AS SELECT");
        }
        if create_table.external {
            unsupported_sql_err!("CREATE EXTERNAL TABLE is not supported");
        }
        if create_table.query.is_some() && !create_table.columns.is_empty() {
            unsupported_sql_err!("CREATE TABLE AS SELECT cannot specify column definitions");
        }
        if !create_table.constraints.is_empty() {
            unsupported_sql_err!("Table constraints are not supported");
        }
        if create_table.location.is_some() {
            unsupported_sql_err!("LOCATION is not supported");
        }
        if create_table.like.is_some() {
            unsupported_sql_err!("LIKE is not supported");
        }
        if create_table.clone.is_some() {
            unsupported_sql_err!("CLONE is not supported");
        }
        if create_table.file_format.is_some() {
            unsupported_sql_err!("File format is not supported");
        }
        if !matches!(create_table.table_options, ast::CreateTableOptions::None) {
            unsupported_sql_err!("Table options are not supported");
        }

        // Parse the table name into an identifier.
        let name = self.normalize(&create_table.name)?;

        if let Some(query) = &create_table.query {
            if create_table.temporary && name.has_qualifier() {
                unsupported_sql_err!("Temporary tables require an unqualified name");
            }
            return Ok(Statement::CreateTable(CreateTable {
                name,
                source: self.plan_select(query)?.into(),
                temporary: create_table.temporary,
                if_not_exists: create_table.if_not_exists,
            }));
        }

        // Convert column definitions to a Daft schema.
        let fields = create_table
            .columns
            .iter()
            .map(|col| {
                // Reject column-level constraints (NOT NULL, DEFAULT, UNIQUE, etc.).
                if !col.options.is_empty() {
                    unsupported_sql_err!("Column constraints on '{}' are not supported", col.name);
                }
                let dtype = sql_dtype_to_dtype(&col.data_type)?;
                Ok(daft_core::prelude::Field::new(
                    col.name.value.clone(),
                    dtype,
                ))
            })
            .collect::<SQLPlannerResult<Vec<_>>>()?;

        // Reject duplicate column names per SQL spec.
        {
            let mut seen = HashSet::new();
            for field in &fields {
                if !seen.insert(field.name.as_ref()) {
                    unsupported_sql_err!("Duplicate column name: {}", field.name);
                }
            }
        }

        let schema = Schema::new(fields);

        Ok(Statement::CreateTable(CreateTable {
            name,
            source: TableSource::Schema(schema.into()),
            temporary: false,
            if_not_exists: create_table.if_not_exists,
        }))
    }

    fn plan_insert(&mut self, insert: &ast::Insert) -> SQLPlannerResult<Statement> {
        let ast::Insert {
            into: true,
            table: ast::TableObject::TableName(name),
            source: Some(query),
            columns,
            or: None,
            ignore: false,
            table_alias: None,
            overwrite: false,
            assignments,
            partitioned: None,
            after_columns,
            on: None,
            returning: None,
            replace_into: false,
            priority: None,
            insert_alias: None,
            settings: None,
            format_clause: None,
            ..
        } = insert
        else {
            unsupported_sql_err!("Expected INSERT INTO <table> [(columns)] SELECT ...");
        };
        if !assignments.is_empty() || !after_columns.is_empty() {
            unsupported_sql_err!("INSERT assignments and partitions are not supported");
        }
        let columns = columns
            .iter()
            .map(|col| {
                self.normalize(&ast::ObjectName::from(vec![col.clone()]))
                    .map(|id| id.name().to_string())
            })
            .collect::<SQLPlannerResult<_>>()?;
        Ok(Statement::Insert {
            name: self.normalize(name)?,
            query: self.plan_query(query)?,
            columns,
        })
    }

    fn plan_use(&self, use_: &ast::Use) -> SQLPlannerResult<Statement> {
        if let ast::Use::Object(name) = use_ {
            let idents = &name.0;
            let catalog = match &idents[0] {
                ast::ObjectNamePart::Identifier(ident) => ident.value.clone(),
                ast::ObjectNamePart::Function(func) => func.name.value.clone(),
            };
            let namespace = if idents.len() > 1 {
                let namespace_parts = idents[1..].iter().map(|part| match part {
                    ast::ObjectNamePart::Identifier(ident) => &ident.value,
                    ast::ObjectNamePart::Function(func) => &func.name.value,
                });
                Some(Identifier::try_new(namespace_parts)?)
            } else {
                None
            };
            return Ok(Statement::Use(Use { catalog, namespace }));
        }
        unsupported_sql_err!("Expected `USE <catalog>` or USE <catalog>.<namespace>")
    }
}

#[cfg(test)]
mod test {
    use daft_session::Session;
    use sqlparser::{dialect::GenericDialect, parser::Parser};

    use super::*;

    fn parse_sql(sql: &str) -> ast::Statement {
        let dialect = GenericDialect {};
        let mut parsed = Parser::parse_sql(&dialect, sql).unwrap();
        assert_eq!(parsed.len(), 1);
        parsed.remove(0)
    }

    #[test]
    fn test_use_catalog() {
        let sql = "USE mycatalog";
        let statement = parse_sql(sql);
        let session = Session::default();
        let mut planner = SQLPlanner::new(&session);
        let plan = planner.plan_statement(&statement).unwrap();

        if let Statement::Use(use_stmt) = plan {
            assert_eq!(use_stmt.catalog, "mycatalog");
            assert_eq!(use_stmt.namespace, None);
        } else {
            panic!("Expected Use statement");
        }
    }

    #[test]
    fn test_use_catalog_with_namespace() -> SQLPlannerResult<()> {
        let sql = "USE mycatalog.myschema";
        let statement = parse_sql(sql);
        let session = Session::default();
        let mut planner = SQLPlanner::new(&session);
        let plan = planner.plan_statement(&statement).unwrap();

        if let Statement::Use(use_stmt) = plan {
            assert_eq!(use_stmt.catalog, "mycatalog");
            assert_eq!(
                use_stmt.namespace,
                Some(Identifier::try_new(vec!["myschema"])?)
            );
            Ok(())
        } else {
            panic!("Expected Use statement");
        }
    }

    #[test]
    fn test_use_catalog_with_multi_level_namespace() -> SQLPlannerResult<()> {
        let sql = "USE mycatalog.myschema.mysubschema";
        let statement = parse_sql(sql);
        let session = Session::default();

        let mut planner = SQLPlanner::new(&session);
        let plan = planner.plan_statement(&statement).unwrap();

        if let Statement::Use(use_stmt) = plan {
            assert_eq!(use_stmt.catalog, "mycatalog");
            assert_eq!(
                use_stmt.namespace,
                Some(Identifier::try_new(vec!["myschema", "mysubschema"])?)
            );
            Ok(())
        } else {
            panic!("Expected Use statement");
        }
    }

    #[test]
    fn test_show_tables_in_catalog_with_namespace() -> SQLPlannerResult<()> {
        let sql = "SHOW TABLES IN mycatalog.myschema";
        let statement = parse_sql(sql);
        let session = Session::default();
        let mut planner = SQLPlanner::new(&session);
        let plan = planner.plan_statement(&statement).unwrap();

        if let Statement::ShowTables(show_tables) = plan {
            assert_eq!(show_tables.catalog, Some("mycatalog".to_string()));
            assert_eq!(show_tables.pattern, Some("myschema.%".to_string()));
            Ok(())
        } else {
            panic!("Expected ShowTables statement");
        }
    }

    #[test]
    fn test_show_tables_in_schema_single_part_namespace() -> SQLPlannerResult<()> {
        let sql = "SHOW TABLES IN SCHEMA myschema";
        let statement = parse_sql(sql);
        let session = Session::default();
        let mut planner = SQLPlanner::new(&session);
        let plan = planner.plan_statement(&statement).unwrap();

        if let Statement::ShowTables(show_tables) = plan {
            assert_eq!(show_tables.catalog, None);
            assert_eq!(show_tables.pattern, Some("myschema.%".to_string()));
            Ok(())
        } else {
            panic!("Expected ShowTables statement");
        }
    }

    #[test]
    fn test_show_tables_in_schema_two_part_name() -> SQLPlannerResult<()> {
        let sql = "SHOW TABLES IN SCHEMA mycatalog.myschema";
        let statement = parse_sql(sql);
        let session = Session::default();
        let mut planner = SQLPlanner::new(&session);
        let plan = planner.plan_statement(&statement).unwrap();

        if let Statement::ShowTables(show_tables) = plan {
            assert_eq!(show_tables.catalog, Some("mycatalog".to_string()));
            assert_eq!(show_tables.pattern, Some("myschema.%".to_string()));
            Ok(())
        } else {
            panic!("Expected ShowTables statement");
        }
    }

    #[test]
    fn test_show_tables_in_database_sets_catalog() {
        let sql = "SHOW TABLES IN DATABASE mycatalog";
        let statement = parse_sql(sql);
        let session = Session::default();
        let mut planner = SQLPlanner::new(&session);
        let plan = planner.plan_statement(&statement).unwrap();

        if let Statement::ShowTables(show_tables) = plan {
            assert_eq!(show_tables.catalog, Some("mycatalog".to_string()));
            assert_eq!(show_tables.pattern, None);
        } else {
            panic!("Expected ShowTables statement");
        }
    }

    // ---- MATERIALIZED VIEWS ----

    fn plan_script(sql: &str) -> SQLPlannerResult<Vec<Statement>> {
        let session = Session::default();
        SQLPlanner::parse_statements(sql)?
            .iter()
            .map(|statement| SQLPlanner::new(&session).plan_parsed(statement))
            .collect()
    }

    #[test]
    fn test_refresh_materialized_view_in_a_script() -> SQLPlannerResult<()> {
        let planned = plan_script(
            "USE cat; refresh materialized view cat.ns.v; REFRESH MATERIALIZED VIEW \"V\" FULL;",
        )?;
        assert!(matches!(planned[0], Statement::Use(_)));
        let Statement::RefreshMaterializedView { name, full } = &planned[1] else {
            panic!("Expected RefreshMaterializedView statement");
        };
        assert_eq!((name.to_string().as_str(), *full), ("cat.ns.v", false));
        let Statement::RefreshMaterializedView { name, full } = &planned[2] else {
            panic!("Expected RefreshMaterializedView statement");
        };
        assert_eq!((name.to_string().as_str(), *full), ("V", true));
        Ok(())
    }

    #[test]
    fn test_refresh_stays_an_ordinary_name() -> SQLPlannerResult<()> {
        let parsed = SQLPlanner::parse_statements(
            "SELECT refresh FROM t; SELECT materialized AS refresh FROM refresh; USE refresh",
        )?;
        assert_eq!(parsed.len(), 3);
        assert!(
            parsed
                .iter()
                .all(|statement| matches!(statement, ParsedStatement::Sql(_)))
        );
        Ok(())
    }

    #[test]
    fn test_refresh_materialized_view_syntax_errors() {
        for sql in [
            "REFRESH MATERIALIZED VIEW",
            "REFRESH MATERIALIZED VIEW v FULL FULL",
            "REFRESH MATERIALIZED VIEW v SELECT 1",
            "REFRESH MATERIALIZED v",
        ] {
            let error = plan_script(sql).err().map(|e| e.to_string());
            assert!(
                error
                    .as_deref()
                    .is_some_and(|e| e.contains("SQL error at Line")),
                "{sql}: {error:?}"
            );
        }
    }

    #[test]
    fn test_alter_materialized_view_in_a_script() -> SQLPlannerResult<()> {
        let planned = plan_script(
            "USE cat; alter materialized view cat.ns.v set auto_refresh_enabled = TRUE; \
             ALTER MATERIALIZED VIEW v SET Auto_Refresh_Interval_Seconds = 300, auto_refresh_enabled = false;",
        )?;
        let Statement::AlterMaterializedView { name, settings } = &planned[1] else {
            panic!("Expected AlterMaterializedView statement");
        };
        assert_eq!(name.to_string(), "cat.ns.v");
        assert_eq!(
            (
                settings.auto_refresh_enabled,
                settings.auto_refresh_interval_seconds
            ),
            (Some(true), None)
        );
        let Statement::AlterMaterializedView { name, settings } = &planned[2] else {
            panic!("Expected AlterMaterializedView statement");
        };
        assert_eq!(name.to_string(), "v");
        assert_eq!(
            (
                settings.auto_refresh_enabled,
                settings.auto_refresh_interval_seconds
            ),
            (Some(false), Some(300))
        );
        Ok(())
    }

    #[test]
    fn test_alter_materialized_view_errors() {
        for (sql, expected) in [
            ("ALTER MATERIALIZED VIEW v", "SQL error at Line"),
            ("ALTER MATERIALIZED VIEW v SET", "SQL error at Line"),
            (
                "ALTER MATERIALIZED VIEW SET auto_refresh_enabled = true",
                "SQL error at Line",
            ),
            (
                "ALTER MATERIALIZED VIEW v SET auto_refresh_enabled = true extra",
                "SQL error at Line",
            ),
            (
                "ALTER MATERIALIZED VIEW v SET auto_refresh_enabled = 2",
                "true or false",
            ),
            (
                "ALTER MATERIALIZED VIEW v SET auto_refresh_interval_seconds = true",
                "whole number",
            ),
            (
                "ALTER MATERIALIZED VIEW v SET incremental_key = 'id'",
                "no option incremental_key",
            ),
            // Other ALTER statements still reach sqlparser and stay unsupported.
            ("ALTER TABLE t ADD COLUMN x INT", "ALTER"),
        ] {
            let error = plan_script(sql).err().map(|e| e.to_string());
            assert!(
                error.as_deref().is_some_and(|e| e.contains(expected)),
                "{sql}: {error:?}"
            );
        }
    }

    #[test]
    fn test_create_materialized_view_rejects_unknown_options_before_planning() {
        for sql in [
            "CREATE MATERIALIZED VIEW v WITH (gpu_class = 'a10') AS SELECT x FROM t",
            "CREATE MATERIALIZED VIEW v WITH (auto_refresh_enabled = 1) AS SELECT x FROM t",
            "CREATE MATERIALIZED VIEW v OPTIONS (auto_refresh_enabled = true) AS SELECT x FROM t",
        ] {
            let error = plan_script(sql).err().map(|e| e.to_string());
            assert!(
                error
                    .as_deref()
                    .is_some_and(|e| !e.contains("Table not found")),
                "{sql}: {error:?}"
            );
        }
    }

    #[test]
    fn test_drop_materialized_view() -> SQLPlannerResult<()> {
        let planned = plan_script("DROP MATERIALIZED VIEW IF EXISTS a, ns.b")?;
        let Statement::DropMaterializedView { names, if_exists } = &planned[0] else {
            panic!("Expected DropMaterializedView statement");
        };
        assert!(*if_exists);
        let names: Vec<String> = names.iter().map(ToString::to_string).collect();
        assert_eq!(names, vec!["a", "ns.b"]);
        assert!(plan_script("DROP MATERIALIZED VIEW a CASCADE").is_err());
        assert!(plan_script("DROP TABLE a").is_err());
        Ok(())
    }

    #[test]
    fn test_create_materialized_view_rejects_unsupported_clauses() {
        for sql in [
            "CREATE OR REPLACE MATERIALIZED VIEW v AS SELECT 1 AS x",
            "CREATE MATERIALIZED VIEW v WITH (incremental_key = '') AS SELECT 1 AS x",
            "CREATE MATERIALIZED VIEW v (a) AS SELECT 1 AS x",
        ] {
            let error = plan_script(sql).err().map(|e| e.to_string());
            assert!(
                error
                    .as_deref()
                    .is_some_and(|e| e.contains("MATERIALIZED VIEW")),
                "{sql}: {error:?}"
            );
        }
    }

    // ---- CREATE TABLE ----

    #[test]
    fn test_create_table_with_catalog_qualified_name() {
        let sql = "CREATE TABLE mycatalog.myschema.mytable (a int, b string)";
        let statement = parse_sql(sql);
        let session = Session::default();
        let mut planner = SQLPlanner::new(&session);
        let plan = planner.plan_statement(&statement).unwrap();

        if let Statement::CreateTable(ct) = plan {
            assert_eq!(ct.name.to_string(), "mycatalog.myschema.mytable");
            assert!(!ct.if_not_exists);
            let TableSource::Schema(schema) = ct.source else {
                panic!("expected schema")
            };
            assert_eq!(schema.len(), 2);
            let field_names: Vec<&str> = schema.field_names().collect();
            assert_eq!(field_names, vec!["a", "b"]);
        } else {
            panic!("Expected CreateTable statement");
        }
    }

    #[test]
    fn test_create_table_if_not_exists() {
        let sql = "CREATE TABLE IF NOT EXISTS tbl (a int)";
        let statement = parse_sql(sql);
        let session = Session::default();
        let mut planner = SQLPlanner::new(&session);
        let plan = planner.plan_statement(&statement).unwrap();

        if let Statement::CreateTable(ct) = plan {
            assert!(ct.if_not_exists);
            assert_eq!(ct.name.to_string(), "tbl");
            let TableSource::Schema(schema) = ct.source else {
                panic!("expected schema")
            };
            assert_eq!(schema.len(), 1);
            let field_names: Vec<&str> = schema.field_names().collect();
            assert_eq!(field_names, vec!["a"]);
        } else {
            panic!("Expected CreateTable statement");
        }
    }

    #[test]
    fn test_create_table_empty_columns() {
        let sql = "CREATE TABLE tbl ()";
        let statement = parse_sql(sql);
        let session = Session::default();
        let mut planner = SQLPlanner::new(&session);
        let plan = planner.plan_statement(&statement).unwrap();

        if let Statement::CreateTable(ct) = plan {
            let TableSource::Schema(schema) = ct.source else {
                panic!("expected schema")
            };
            assert_eq!(schema.len(), 0);
        } else {
            panic!("Expected CreateTable statement");
        }
    }

    #[test]
    fn test_create_table_duplicate_columns() {
        let sql = "CREATE TABLE tbl (a int, a string)";
        let statement = parse_sql(sql);
        let session = Session::default();
        let mut planner = SQLPlanner::new(&session);
        let result = planner.plan_statement(&statement);
        assert!(result.is_err());
        assert!(
            result
                .unwrap_err()
                .to_string()
                .contains("Duplicate column name: a")
        );
    }
}
