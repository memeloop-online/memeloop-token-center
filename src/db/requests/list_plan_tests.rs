use super::*;

#[tokio::test]
async fn postgres_recent_native_probe_requires_tenant_lookahead_at_the_inclusive_floor() {
    let Ok(url) = std::env::var("MTC_TEST_POSTGRES_URL") else {
        return;
    };
    let db = Database::connect(&url).await.unwrap();
    let mut tx = db.pool.begin().await.unwrap();
    sqlx::raw_sql(
        "CREATE TEMP TABLE tenants(id TEXT, external_id TEXT) ON COMMIT DROP;
         CREATE TEMP TABLE request_records(tenant_id TEXT, created_at BIGINT) ON COMMIT DROP;
         INSERT INTO tenants VALUES ('t1','one'),('t2','two');
         INSERT INTO request_records VALUES ('t1',9),('t1',10),('t1',10),
                                              ('t2',10),('t2',10),('t2',11);",
    )
    .execute(&mut *tx)
    .await
    .unwrap();
    for (scope, expected) in [
        (RequestListScope::Tenant("one"), 0),
        (RequestListScope::Tenant("two"), 1),
        (RequestListScope::Tenant("missing"), 0),
        (RequestListScope::Global, 1),
    ] {
        let probe = recent_native_probe(scope, 10, 2);
        let rows = Database::fetch_request_rows(&mut *tx, probe).await.unwrap();
        assert_eq!(rows.len(), expected);
    }
    tx.rollback().await.unwrap();
    db.close().await;
}

#[test]
fn first_operator_page_prunes_only_older_days_in_every_source() {
    const DAY: i64 = 86_400_000;
    let first = RequestListFilter {
        limit: 100,
        lookahead: true,
        typed_ast: Some(TypedFilterAst::default()),
        ..Default::default()
    };
    let recent = first.recent_operator_page(3 * DAY).unwrap();
    assert_eq!(recent.from_created_at, Some(2 * DAY));
    assert_eq!(recent, first.recent_operator_page(4 * DAY - 1).unwrap());
    assert_eq!(recent.to_created_at, None);
    for scope in [
        RequestListScope::Global,
        RequestListScope::Tenant("default"),
    ] {
        let probe = recent_native_probe(scope, 2 * DAY, i64::MAX - 1);
        assert_eq!(
            probe.binds.last(),
            Some(&RequestListBind::I64(CONTROL_PAGE_LIMIT as i64))
        );
        assert!(probe.statement.contains(" LIMIT 1 OFFSET "));
        assert!(!probe.statement.contains("ORDER BY"));
        let query = build_request_list_query_with_partition(scope, &recent, None, true);
        assert!(query.statement.contains("AND r.created_at >= 172800000"));
        assert_eq!(
            query
                .binds
                .iter()
                .filter(|b| **b == RequestListBind::I64(2 * DAY))
                .count(),
            3
        );
        assert_eq!(
            query
                .binds
                .iter()
                .filter(|b| **b == RequestListBind::I64(101))
                .count(),
            4
        );
        assert!(
            !build_request_list_query(scope, &first)
                .statement
                .contains("172800000")
        );
    }
    for other in [
        RequestListFilter {
            lookahead: false,
            ..first.clone()
        },
        RequestListFilter {
            before_created_at: Some(3 * DAY),
            before_id: Some(Uuid::nil()),
            ..first.clone()
        },
        RequestListFilter {
            key_id: Some(Uuid::nil()),
            ..first.clone()
        },
        RequestListFilter {
            from_created_at: Some(0),
            ..first.clone()
        },
    ] {
        assert!(other.recent_operator_page(3 * DAY).is_none());
    }
}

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
        assert!(
            RequestListFilter {
                limit: 100,
                lookahead: true,
                typed_ast: Some(ast.clone()),
                ..Default::default()
            }
            .recent_operator_page(1_800_000_000_000)
            .is_none()
        );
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
