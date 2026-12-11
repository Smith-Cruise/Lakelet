use crate::statements::ExtendedStatement;
use datafusion::common::Result;
use datafusion::common::{Diagnostic, Span};
use datafusion::config::{ConfigNonZeroUsize, SqlParserOptions};
use datafusion::error::DataFusionError;
use datafusion::logical_expr::sqlparser::keywords::Keyword;
use datafusion::logical_expr::sqlparser::parser::{Parser, ParserError};
use datafusion::logical_expr::sqlparser::tokenizer::{Token, TokenWithSpan, Tokenizer};
use sqlparser::ast::{Expr, ObjectName, ShowStatementFilter, Statement};
use sqlparser::dialect::{DatabricksDialect, Dialect};
use std::any::TypeId;
use std::collections::VecDeque;

// Use `Parser::expected` instead, if possible
macro_rules! parser_err {
    ($MSG:expr $(; diagnostic = $DIAG:expr)?) => {{

        let err = DataFusionError::from(ParserError::ParserError($MSG.to_string()));
        $(
            let err = err.with_diagnostic($DIAG);
        )?
        Err(err)
    }};
}

const DEFAULT_RECURSION_LIMIT: usize = 50;
const DEFAULT_DIALECT: LakeletDialect = LakeletDialect {};

#[derive(Debug)]
struct LakeletDialect;

impl Dialect for LakeletDialect {
    fn dialect(&self) -> TypeId {
        TypeId::of::<DatabricksDialect>()
    }

    fn is_delimited_identifier_start(&self, ch: char) -> bool {
        matches!(ch, '`')
    }

    fn is_identifier_start(&self, ch: char) -> bool {
        matches!(ch, 'a'..='z' | 'A'..='Z' | '_')
    }

    fn is_identifier_part(&self, ch: char) -> bool {
        matches!(ch, 'a'..='z' | 'A'..='Z' | '0'..='9' | '_' | '$')
    }

    fn supports_filter_during_aggregation(&self) -> bool {
        true
    }

    fn supports_group_by_expr(&self) -> bool {
        true
    }

    fn supports_table_versioning(&self) -> bool {
        true
    }

    fn supports_lambda_functions(&self) -> bool {
        true
    }

    fn supports_select_wildcard_except(&self) -> bool {
        true
    }

    fn require_interval_qualifier(&self) -> bool {
        true
    }

    fn supports_struct_literal(&self) -> bool {
        true
    }

    fn supports_map_literal_with_angle_brackets(&self) -> bool {
        true
    }

    fn supports_create_table_using(&self) -> bool {
        true
    }

    fn supports_nested_comments(&self) -> bool {
        true
    }

    fn supports_group_by_with_modifier(&self) -> bool {
        true
    }

    fn supports_values_as_table_factor(&self) -> bool {
        true
    }

    fn parse_infix(
        &self,
        parser: &mut Parser,
        left: &Expr,
        precedence: u8,
    ) -> Option<std::result::Result<Expr, ParserError>> {
        // TODO: Remove this workaround once sqlparser is upgraded to 0.63+
        // (fixed upstream in apache/datafusion-sqlparser-rs#2207).
        // sqlparser 0.62 parses the right operand at the lowest precedence.
        // Use the precedence of IS so AND and OR bind outside the predicate.
        if parser.parse_keywords(&[Keyword::IS, Keyword::DISTINCT, Keyword::FROM]) {
            Some(
                parser
                    .parse_subexpr(precedence)
                    .map(|right| Expr::IsDistinctFrom(Box::new(left.clone()), Box::new(right))),
            )
        } else if parser.parse_keywords(&[
            Keyword::IS,
            Keyword::NOT,
            Keyword::DISTINCT,
            Keyword::FROM,
        ]) {
            Some(
                parser
                    .parse_subexpr(precedence)
                    .map(|right| Expr::IsNotDistinctFrom(Box::new(left.clone()), Box::new(right))),
            )
        } else {
            None
        }
    }
}

pub struct ExtendedParserBuilder<'a> {
    /// The SQL string to parse
    sql: &'a str,
    /// The Dialect to use.
    dialect: &'a dyn Dialect,
    /// The recursion limit while parsing
    recursion_limit: usize,
}

impl<'a> ExtendedParserBuilder<'a> {
    /// Create a new parser builder for the specified tokens.
    pub fn new(sql: &'a str) -> Self {
        Self {
            sql,
            dialect: &DEFAULT_DIALECT,
            recursion_limit: DEFAULT_RECURSION_LIMIT,
        }
    }

    pub fn build(self) -> Result<ExtendedParser<'a>> {
        let mut tokenizer = Tokenizer::new(self.dialect, self.sql);
        // Convert TokenizerError -> ParserError
        let tokens = tokenizer
            .tokenize_with_location()
            .map_err(ParserError::from)?;

        Ok(ExtendedParser {
            parser: Parser::new(self.dialect)
                .with_tokens_with_locations(tokens)
                .with_recursion_limit(self.recursion_limit),
            options: SqlParserOptions {
                recursion_limit: ConfigNonZeroUsize::try_new(self.recursion_limit)?,
                ..Default::default()
            },
        })
    }
}

pub struct ExtendedParser<'a> {
    parser: Parser<'a>,
    options: SqlParserOptions,
}

impl<'a> ExtendedParser<'a> {
    /// Parse an identifier supplied as a procedure's table argument using the SQL dialect.
    pub(crate) fn parse_table_name(name: &'a str) -> Result<ObjectName> {
        let mut parser = ExtendedParserBuilder::new(name).build()?;
        let name = parser.parser.parse_object_name(false)?;
        if parser.parser.peek_token() != Token::EOF {
            return parser.expected("end of table name", parser.parser.peek_token());
        }
        Ok(name)
    }

    pub fn parse_sql(sql: &str) -> Result<VecDeque<ExtendedStatement>> {
        let mut parser = ExtendedParserBuilder::new(sql).build()?;
        parser.parse_statements()
    }

    pub fn parse_statements(&mut self) -> Result<VecDeque<ExtendedStatement>> {
        let mut stmts = VecDeque::new();
        let mut expecting_statement_delimiter = false;
        loop {
            // ignore empty statements (between successive statement delimiters)
            while self.parser.consume_token(&Token::SemiColon) {
                expecting_statement_delimiter = false;
            }

            if self.parser.peek_token() == Token::EOF {
                break;
            }
            if expecting_statement_delimiter {
                return self.expected("end of statement", self.parser.peek_token());
            }

            let statement = self.parse_statement()?;
            stmts.push_back(statement);
            expecting_statement_delimiter = true;
        }
        Ok(stmts)
    }

    fn expected<T>(&self, expected: &str, found: TokenWithSpan) -> Result<T> {
        let sql_parser_span = found.span;
        let span = Span::try_from_sqlparser_span(sql_parser_span);
        let diagnostic = Diagnostic::new_error(
            format!("Expected: {expected}, found: {found}{}", found.span.start),
            span,
        );
        parser_err!(
            format!("Expected: {expected}, found: {found}{}", found.span.start);
            diagnostic=
            diagnostic
        )
    }

    pub fn parse_statement(&mut self) -> Result<ExtendedStatement> {
        match self.parser.peek_token().token {
            Token::Word(w) => {
                match w.keyword {
                    Keyword::SHOW => {
                        self.parser.advance_token();
                        self.parse_show()
                    }
                    // Keyword::CREATE => {
                    //     self.parser.next_token(); // CREATE
                    //     self.parse_create()
                    // }
                    // Keyword::COPY => {
                    //     if let Token::Word(w) = self.parser.peek_nth_token(1).token {
                    //         // use native parser for COPY INTO
                    //         if w.keyword == Keyword::INTO {
                    //             return self.parse_and_handle_statement();
                    //         }
                    //     }
                    //     self.parser.next_token(); // COPY
                    //     self.parse_copy()
                    // }
                    // Keyword::EXPLAIN => {
                    //     self.parser.next_token(); // EXPLAIN
                    //     self.parse_explain()
                    // }
                    _ => {
                        // use sqlparser-rs parser
                        self.parse_and_handle_statement()
                    }
                }
            }
            _ => {
                // use the native parser
                self.parse_and_handle_statement()
            }
        }
    }

    fn parse_show(&mut self) -> Result<ExtendedStatement> {
        let token = self.parser.peek_token();
        if let Token::Word(w) = &token.token
            && w.keyword == Keyword::VARIABLES
        {
            self.parser.advance_token();
            return self.parse_show_variables();
        }
        Ok(ExtendedStatement::SQLStatement(Box::from(
            self.parser.parse_show()?,
        )))
    }

    fn parse_show_variables(&mut self) -> Result<ExtendedStatement> {
        let filter = self.parse_show_like_filter()?;

        Ok(ExtendedStatement::SQLStatement(Box::new(
            Statement::ShowVariables {
                filter,
                global: false,
                session: false,
            },
        )))
    }

    fn parse_show_like_filter(&mut self) -> Result<Option<ShowStatementFilter>> {
        if self.parser.parse_keyword(Keyword::LIKE) {
            Ok(Some(ShowStatementFilter::Like(
                self.parser
                    .parse_literal_string()
                    .map_err(DataFusionError::from)?,
            )))
        } else {
            Ok(None)
        }
    }

    /// Helper method to parse a statement and handle errors consistently, especially for recursion limits
    fn parse_and_handle_statement(&mut self) -> Result<ExtendedStatement> {
        self.parser
            .parse_statement()
            .map(|stmt| ExtendedStatement::SQLStatement(Box::from(stmt)))
            .map_err(|e| match e {
                ParserError::RecursionLimitExceeded => DataFusionError::SQL(
                    Box::new(ParserError::RecursionLimitExceeded),
                    Some(format!(
                        " (current limit: {})",
                        self.options.recursion_limit
                    )),
                ),
                other => DataFusionError::SQL(Box::new(other), None),
            })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::statements::ExtendedStatement::SQLStatement;
    use sqlparser::ast::{
        Ident, ObjectName, ObjectNamePart, ShowStatementFilter, ShowStatementFilterPosition,
        ShowStatementInClause, ShowStatementOptions, Statement, Use,
    };

    #[test]
    fn test_show_catalogs() -> Result<()> {
        let statement = ExtendedParser::parse_sql("show catalogs")?;
        let stmt = &statement[0];
        assert_eq!(
            SQLStatement(Box::new(Statement::ShowCatalogs {
                terse: false,
                history: false,
                show_options: ShowStatementOptions {
                    show_in: None,
                    starts_with: None,
                    limit: None,
                    limit_from: None,
                    filter_position: None,
                },
            })),
            *stmt
        );
        Ok(())
    }

    #[test]
    fn test_show_catalogs_like() -> Result<()> {
        let statement = ExtendedParser::parse_sql("show catalogs like '%foo%'")?;
        let stmt = &statement[0];
        assert_eq!(
            SQLStatement(Box::new(Statement::ShowCatalogs {
                terse: false,
                history: false,
                show_options: ShowStatementOptions {
                    filter_position: Some(ShowStatementFilterPosition::Suffix(
                        ShowStatementFilter::Like("%foo%".to_string()),
                    )),
                    show_in: None,
                    starts_with: None,
                    limit: None,
                    limit_from: None,
                },
            })),
            *stmt
        );
        Ok(())
    }

    #[test]
    fn test_use_catalog() -> Result<()> {
        let statement = ExtendedParser::parse_sql("use catalog test")?;
        let stmt = &statement[0];
        let use_statement =
            Statement::Use(Use::Catalog(ObjectName(vec![ObjectNamePart::Identifier(
                Ident::new("test"),
            )])));
        let expected = ExtendedStatement::SQLStatement(Box::new(use_statement));
        assert_eq!(expected, *stmt);
        Ok(())
    }

    #[test]
    fn test_show_databases() -> Result<()> {
        let statement = ExtendedParser::parse_sql("show schemas")?;
        let stmt = &statement[0];
        let expected_statement = SQLStatement(Box::new(Statement::ShowSchemas {
            terse: false,
            history: false,
            show_options: ShowStatementOptions {
                show_in: None,
                starts_with: None,
                limit: None,
                limit_from: None,
                filter_position: None,
            },
        }));
        assert_eq!(expected_statement, *stmt);
        Ok(())
    }

    #[test]
    fn test_show_schemas_like() -> Result<()> {
        let statement = ExtendedParser::parse_sql("show schemas like '%foo%'")?;
        let stmt = &statement[0];
        let expected_statement = SQLStatement(Box::new(Statement::ShowSchemas {
            terse: false,
            history: false,
            show_options: ShowStatementOptions {
                show_in: None,
                starts_with: None,
                limit: None,
                limit_from: None,
                filter_position: Some(ShowStatementFilterPosition::Suffix(
                    ShowStatementFilter::Like("%foo%".to_string()),
                )),
            },
        }));
        assert_eq!(expected_statement, *stmt);
        Ok(())
    }

    #[test]
    fn test_show_schemas_from_catalog_like() -> Result<()> {
        let statements = ExtendedParser::parse_sql("show schemas from internal like '%schema%'")?;
        let SQLStatement(statement) = &statements[0];
        let Statement::ShowSchemas { show_options, .. } = statement.as_ref() else {
            panic!("expected SHOW SCHEMAS statement");
        };
        let show_in = show_options.show_in.as_ref().expect("expected FROM scope");

        assert_eq!(show_in.clause, ShowStatementInClause::FROM);
        assert_eq!(
            show_in.parent_name.as_ref().unwrap().to_string(),
            "internal"
        );
        assert_eq!(
            show_options.filter_position,
            Some(ShowStatementFilterPosition::Suffix(
                ShowStatementFilter::Like("%schema%".to_string())
            ))
        );
        Ok(())
    }

    #[test]
    fn test_show_tables_like() -> Result<()> {
        let statement = ExtendedParser::parse_sql("show tables like '%foo%'")?;
        let stmt = &statement[0];
        let expected_statement = SQLStatement(Box::new(Statement::ShowTables {
            terse: false,
            history: false,
            extended: false,
            full: false,
            external: false,
            show_options: ShowStatementOptions {
                show_in: None,
                starts_with: None,
                limit: None,
                limit_from: None,
                filter_position: Some(ShowStatementFilterPosition::Suffix(
                    ShowStatementFilter::Like("%foo%".to_string()),
                )),
            },
        }));
        assert_eq!(expected_statement, *stmt);
        Ok(())
    }

    #[test]
    fn test_show_tables_from_schema() -> Result<()> {
        let statements = ExtendedParser::parse_sql("show tables from information_schema")?;
        let SQLStatement(statement) = &statements[0];
        let Statement::ShowTables { show_options, .. } = statement.as_ref() else {
            panic!("expected SHOW TABLES statement");
        };

        assert_eq!(
            show_options
                .show_in
                .as_ref()
                .unwrap()
                .parent_name
                .as_ref()
                .unwrap()
                .to_string(),
            "information_schema"
        );
        Ok(())
    }

    #[test]
    fn test_show_tables_from_catalog_schema_like() -> Result<()> {
        let statements = ExtendedParser::parse_sql(
            "show tables from internal.information_schema like '%table%'",
        )?;
        let SQLStatement(statement) = &statements[0];
        let Statement::ShowTables { show_options, .. } = statement.as_ref() else {
            panic!("expected SHOW TABLES statement");
        };

        assert_eq!(
            show_options
                .show_in
                .as_ref()
                .unwrap()
                .parent_name
                .as_ref()
                .unwrap()
                .to_string(),
            "internal.information_schema"
        );
        assert_eq!(
            show_options.filter_position,
            Some(ShowStatementFilterPosition::Suffix(
                ShowStatementFilter::Like("%table%".to_string())
            ))
        );
        Ok(())
    }

    #[test]
    fn test_show_variables() -> Result<()> {
        let statement = ExtendedParser::parse_sql("show variables")?;
        let stmt = &statement[0];
        let expected_statement = SQLStatement(Box::new(Statement::ShowVariables {
            filter: None,
            global: false,
            session: false,
        }));
        assert_eq!(expected_statement, *stmt);
        Ok(())
    }

    #[test]
    fn test_show_variables_like() -> Result<()> {
        let statement = ExtendedParser::parse_sql("show variables like '%xxxxxxx%'")?;
        let stmt = &statement[0];
        let expected_statement = SQLStatement(Box::new(Statement::ShowVariables {
            filter: Some(ShowStatementFilter::Like("%xxxxxxx%".to_string())),
            global: false,
            session: false,
        }));
        assert_eq!(expected_statement, *stmt);
        Ok(())
    }

    #[test]
    fn test_parse_multiple_statements() -> Result<()> {
        let statements = ExtendedParser::parse_sql("show catalogs; show variables;")?;

        assert_eq!(statements.len(), 2);
        assert_eq!(
            statements[0],
            SQLStatement(Box::new(Statement::ShowCatalogs {
                terse: false,
                history: false,
                show_options: ShowStatementOptions {
                    show_in: None,
                    starts_with: None,
                    limit: None,
                    limit_from: None,
                    filter_position: None,
                },
            }))
        );
        assert_eq!(
            statements[1],
            SQLStatement(Box::new(Statement::ShowVariables {
                filter: None,
                global: false,
                session: false,
            }))
        );
        Ok(())
    }

    #[test]
    fn test_simple_sql() -> Result<()> {
        // let statement = ExtendedParser::parse_sql("desc a")?;
        // match &statement[0] {
        //     ExtendedStatement::SQLStatement(stmt) => match stmt.as_ref() {
        //         Statement::Use(use_stmt) => {
        //             println!("use {:?}", use_stmt);
        //         }
        //         _ => {
        //             println!("{:?}", stmt)
        //         }
        //     },
        //     _ => {
        //         println!("{:?}", statement[0]);
        //     }
        // }
        Ok(())
    }

    #[tokio::test]
    async fn test_show_tables_logical_plan() -> Result<()> {
        // let statement = ExtendedParser::parse_sql("show tables")?;
        // println!("{:?}", statement);
        // let planner = ExtendedQueryPlanner::new()?;
        // let logical_plan = planner.create_logical_plan(&statement[0]).await?;
        // println!("{:?}", logical_plan);
        Ok(())
    }

    #[tokio::test]
    async fn test_logical_plan() -> Result<()> {
        // let statement = ExtendedParser::parse_sql("show catalogs")?;
        // println!("{:?}", statement);
        // let planner = ExtendedQueryPlanner::new()?;
        // let logical_plan = planner.create_logical_plan(&statement[0]).await?;
        // println!("{:?}", logical_plan);
        // let physical_plan = planner.create_physical_plan(&logical_plan).await?;
        // println!("{:?}", physical_plan);
        // let mut batch_stream = planner.execute_physical_plan(physical_plan.clone()).await?;
        // while let Some(batch) = batch_stream.next().await {
        //     let batch = batch?;
        //     println!("收到 batch，包含 {} 行", batch.num_rows());
        //     arrow::util::pretty::print_batches(&[batch])?;
        // }
        // physical_plan.execute()
        Ok(())
    }

    #[tokio::test]
    async fn test_datafusion() -> Result<()> {
        // let sql = "use test";
        // let ctx = SessionContext::new();
        // // ctx.register_table()
        // let df = ctx.sql(sql).await?;
        // let df = df.collect().await?;
        // println!("{:?}", df);
        Ok(())
    }
}
