use super::*;
use std::cell::Cell;

const ADDRESS: IpAddr = IpAddr::V4(Ipv4Addr::new(198, 51, 100, 10));
const OTHER_ADDRESS: IpAddr = IpAddr::V4(Ipv4Addr::new(198, 51, 100, 11));

fn fixed_plan() -> Plan {
    let mut plan: Plan = serde_json::from_str(include_str!("plan.example.json")).unwrap();
    plan.node_id = "fixture-node-a".into();
    plan.comparison_node_id = plan.node_id.clone();
    plan.exit.expected_ip = Some(ADDRESS);
    plan.exit.comparison_expected_ip = None;
    plan
}

fn baseline_plan() -> Plan {
    let mut plan = fixed_plan();
    plan.exit.baseline = true;
    plan.exit.expected_ip = None;
    plan
}

#[test]
fn baseline_requires_explicit_opt_in() {
    for null_fields in [false, true] {
        let mut raw: Value = serde_json::from_str(include_str!("plan.example.json")).unwrap();
        for field in ["expected_ip", "comparison_expected_ip"] {
            if null_fields {
                raw["exit"][field] = Value::Null;
            } else {
                raw["exit"].as_object_mut().unwrap().remove(field);
            }
        }
        for enabled in [None, Some(false), Some(true)] {
            if let Some(enabled) = enabled {
                raw["exit"]["baseline"] = json!(enabled);
            } else {
                raw["exit"].as_object_mut().unwrap().remove("baseline");
            }
            let plan: Plan = serde_json::from_value(raw.clone()).unwrap();
            assert_eq!(plan.exit.baseline, enabled.unwrap_or(false));
            assert_eq!(
                plan.validate(),
                if enabled == Some(true) {
                    Ok(())
                } else {
                    Err("expected_exit_required")
                }
            );
        }
    }
    assert_eq!(fixed_plan().validate(), Ok(()));
}

#[test]
fn baseline_rejects_fixed_expectations_and_other_nodes() {
    for (expected, comparison, node) in [
        (Some(ADDRESS), None, "fixture-node-a"),
        (None, Some(ADDRESS), "fixture-node-a"),
        (None, None, "fixture-node-b"),
    ] {
        let mut plan = baseline_plan();
        plan.exit.expected_ip = expected;
        plan.exit.comparison_expected_ip = comparison;
        plan.comparison_node_id = node.into();
        assert_eq!(
            plan.validate(),
            Err("baseline_requires_same_node_without_expected_ips")
        );
    }
    let mut plan = baseline_plan();
    plan.node_id = "direct".into();
    plan.comparison_node_id = "direct".into();
    assert_eq!(plan.validate(), Err("proxy_node_required"));

    let mut fixed = fixed_plan();
    fixed.comparison_node_id = "fixture-node-b".into();
    assert_eq!(fixed.validate(), Err("comparison_exit_required"));
    fixed.exit.comparison_expected_ip = Some(OTHER_ADDRESS);
    assert_eq!(fixed.validate(), Ok(()));
}

#[tokio::test]
async fn baseline_observation_is_optional_once_and_uses_shared_budget() {
    let budget = Budget::new();
    budget.admit().unwrap();
    let observations = Cell::new(0);
    // The observer models the already-metered Http::get boundary; it performs
    // no socket, engine or NAS work. Production passes observe_exit on lease A.
    let observe = || async {
        budget.admit()?;
        observations.set(observations.get() + 1);
        Ok(ADDRESS)
    };
    let fixed = expected_exit_ip(&fixed_plan().exit, observe()).await;
    assert_eq!(fixed, Ok(ADDRESS));
    assert_eq!(observations.get(), 0);
    assert_eq!(budget.snapshot().0, 1);

    let mut missing = fixed_plan();
    missing.exit.expected_ip = None;
    assert_eq!(
        expected_exit_ip(&missing.exit, observe()).await,
        Err("expected_exit_required")
    );
    assert_eq!(observations.get(), 0);
    assert_eq!(budget.snapshot().0, 1);

    let baseline = expected_exit_ip(&baseline_plan().exit, observe()).await;
    assert_eq!(baseline, Ok(ADDRESS));
    assert_eq!(observations.get(), 1);
    assert_eq!(budget.snapshot().0, 2);
}

#[tokio::test]
async fn baseline_failure_and_exhaustion_do_not_retry_or_reset_budget() {
    let plan = baseline_plan();
    let budget = Budget::new();
    for _ in 0..budget::MAX_REQUESTS - 1 {
        budget.admit().unwrap();
    }
    let observations = Cell::new(0);
    let failed = expected_exit_ip(&plan.exit, async {
        budget.admit()?;
        observations.set(observations.get() + 1);
        Err("fixture_failure")
    })
    .await;
    assert_eq!(failed, Err("fixture_failure"));
    assert_eq!(observations.get(), 1);
    assert_eq!(budget.snapshot().0, budget::MAX_REQUESTS);

    let exhausted = expected_exit_ip(&plan.exit, async {
        budget.admit()?;
        observations.set(observations.get() + 1);
        Ok(ADDRESS)
    })
    .await;
    assert_eq!(exhausted, Err("request_or_time_budget"));
    assert_eq!(observations.get(), 1);
    assert_eq!(budget.snapshot().0, budget::MAX_REQUESTS);
}

#[tokio::test]
async fn baseline_keeps_exact_checks_and_is_not_reused_between_invocations() {
    let plan = baseline_plan();
    let expected = expected_exit_ip(&plan.exit, async { Ok(ADDRESS) })
        .await
        .unwrap();
    let key = [7; 32];
    let reference = verify_exit(ADDRESS, expected, &key).unwrap();
    assert!(input::hash(&reference));
    assert!(!reference.contains(&ADDRESS.to_string()));
    assert_eq!(
        verify_exit(OTHER_ADDRESS, expected, &key),
        Err("exit_mismatch")
    );
    assert!(plan.exit.expected_ip.is_none());
    assert!(plan.exit.comparison_expected_ip.is_none());
    assert_eq!(
        expected_exit_ip(&plan.exit, async { Err("next_invocation_failed") }).await,
        Err("next_invocation_failed")
    );
}

#[test]
fn baseline_requires_successful_well_formed_exit_response() {
    let mut exit = baseline_plan().exit;
    let response = |status, bytes: &[u8]| http::Response {
        status,
        headers: ::http::HeaderMap::new(),
        bytes: bytes.to_vec(),
        url: Url::parse("https://exit-fixture.invalid/ip").unwrap(),
        redirects: 0,
    };
    let body = br#"{"ip":"198.51.100.10"}"#;
    assert_eq!(
        exit_address(&response(::http::StatusCode::OK, body), &exit),
        Ok(ADDRESS)
    );
    for status in [
        ::http::StatusCode::UNAUTHORIZED,
        ::http::StatusCode::FORBIDDEN,
        ::http::StatusCode::INTERNAL_SERVER_ERROR,
    ] {
        assert_eq!(
            exit_address(&response(status, body), &exit),
            Err("exit_status")
        );
    }
    for body in [
        b"not-json".as_slice(),
        br#"{"ip":42}"#,
        br#"{"ip":"invalid"}"#,
    ] {
        assert!(exit_address(&response(::http::StatusCode::OK, body), &exit).is_err());
    }
    exit.json_pointer = None;
    assert_eq!(
        exit_address(&response(::http::StatusCode::OK, b"198.51.100.10\n"), &exit),
        Ok(ADDRESS)
    );
}
