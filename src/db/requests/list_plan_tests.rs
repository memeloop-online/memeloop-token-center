use super::*;

#[test]
fn operator_typed_page_only_joins_filter_dependencies_before_limit() {
    use crate::filter_ast::TypedFilterCondition;
    let page = |ast| {
        build_request_list_query(
            RequestListScope::Tenant("scoped"),
            &RequestListFilter {
                limit: 100,
                lookahead: true,
                typed_ast: ast,
                ..Default::default()
            },
        )
    };
    // The actual /requests POST always has an AST, even on the first page.
    let empty = page(Some(TypedFilterAst::default()));
    let plain = page(None);
    assert_eq!(empty.statement, plain.statement);
    assert_eq!(empty.binds, plain.binds);
    assert_eq!(empty.binds.last(), Some(&RequestListBind::I64(101)));
    for (field, value, terminal, cost) in [
        (
            TypedFilterField::SessionId,
            TypedFilterValue::Text("session".into()),
            false,
            false,
        ),
        (
            TypedFilterField::Status,
            TypedFilterValue::Status("pending".into()),
            true,
            false,
        ),
        (
            TypedFilterField::CostMicros,
            TypedFilterValue::MoneyMicros(1),
            false,
            true,
        ),
    ] {
        let ast = TypedFilterAst {
            conditions: vec![TypedFilterCondition {
                field,
                value,
                operator: TypedFilterOperator::Equals,
                upper: None,
            }],
            ..Default::default()
        };
        ast.validate().unwrap();
        let sql = page(Some(ast)).statement;
        // One display join always remains after each bounded source.
        assert_eq!(
            sql.matches("JOIN proxy_operational_terminals op").count(),
            1 + usize::from(terminal)
        );
        assert_eq!(
            sql.matches("JOIN generation_stats_facts facts").count(),
            1 + usize::from(cost)
        );
    }
}

#[test]
fn operator_history_uses_stable_identity_after_credential_purge() {
    let query = build_request_list_query(
        RequestListScope::Global,
        &RequestListFilter {
            limit: 25,
            ..Default::default()
        },
    );
    assert!(query.statement.contains("LEFT JOIN key_records k"));
    assert!(query.statement.contains("LEFT JOIN principals p"));
    assert!(query.statement.contains("__retired_credential__"));
    assert!(query.statement.contains("__retired_principal__"));
    assert!(
        !query
            .statement
            .contains("SELECT identity_key.id FROM key_records")
    );
}

#[tokio::test]
async fn postgres_operator_page_bounds_history_before_display_joins() {
    let Ok(url) = std::env::var("MTC_TEST_POSTGRES_URL") else {
        return;
    };
    let database = Database::connect(&url).await.unwrap();
    database.migrate().await.unwrap();
    for scope in [
        RequestListScope::Global,
        RequestListScope::Tenant("default"),
        RequestListScope::Key(Uuid::nil(), None),
    ] {
        let query = build_request_list_query(
            scope,
            &RequestListFilter {
                limit: 100,
                lookahead: true,
                typed_ast: scope
                    .includes_operator_identity()
                    .then_some(TypedFilterAst {
                        logical_operator: crate::filter_ast::TypedFilterLogicalOperator::And,
                        conditions: vec![],
                    }),
                ..Default::default()
            },
        );
        let mut statement = sqlx::query(sqlx::AssertSqlSafe(format!(
            "EXPLAIN (FORMAT TEXT, COSTS OFF) {}",
            query.statement
        )));
        for value in query.binds {
            statement = match value {
                RequestListBind::I64(value) => statement.bind(value),
                RequestListBind::Text(value) => statement.bind(value),
            };
        }
        let rows = statement.fetch_all(&database.pool).await.unwrap();
        let lines: Vec<String> = rows.iter().map(|row| row.get(0)).collect();
        let mut ancestors: Vec<(usize, &str)> = Vec::new();
        let mut native_scans = 0;
        for line in &lines {
            let indent = line.len() - line.trim_start().len();
            let node = line.trim_start().trim_start_matches("->").trim_start();
            // EXPLAIN annotations are not plan nodes.
            if !line.contains("->") && indent != 0 {
                continue;
            }
            while ancestors.last().is_some_and(|(depth, _)| *depth >= indent) {
                ancestors.pop();
            }
            if node.contains("Scan") && node.contains(" on request_records") {
                native_scans += 1;
                let bounded_source_count = ancestors
                    .iter()
                    .filter(|(_, ancestor)| ancestor.starts_with("Limit"))
                    .count();
                assert!(
                    // A materialized native page runs as a separate subplan
                    // outside the final UNION limit.
                    bounded_source_count
                        >= if scope.includes_operator_identity() {
                            2
                        } else {
                            1
                        },
                    "historical scan must be bounded before display joins:\n{}",
                    lines.join("\n")
                );
            }
            ancestors.push((indent, node));
        }
        assert!(
            native_scans > 0,
            "the actual generated query must scan history"
        );
    }
}
