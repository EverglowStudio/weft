use buffa::Message;
use weft_plugin_sdk::*;

fn invocation() -> Invocation {
    Invocation {
        request_id: "action-request".into(),
        attempt: 7,
        lease_id: 19,
        instance_id: "action-instance".into(),
        ..Default::default()
    }
}

#[test]
fn action_envelopes_include_invocation_and_context_at_the_existing_bound() {
    let mut request = ActionRequest {
        invocation: Some(invocation()).into(),
        action: "fixture.echo.v1".into(),
        // The generic protocol does not impose a site's smaller payload bound.
        payload: vec![0xff; 64 * 1024],
        context: vec![0; MAX_CONTROL_BYTES],
        ..Default::default()
    };
    let excess = request.try_encoded_len().unwrap() as usize - MAX_CONTROL_BYTES;
    request.context.truncate(request.context.len() - excess);
    assert_eq!(
        request.try_encoded_len().unwrap() as usize,
        MAX_CONTROL_BYTES
    );
    check_action_request(&request).unwrap();
    request.context.push(0);
    assert_eq!(
        check_action_request(&request).unwrap_err().code,
        ErrorCode::ResourceExhausted
    );

    let mut response = ActionResponse {
        invocation: Some(invocation()).into(),
        payload: vec![0xff; MAX_CONTROL_BYTES],
        ..Default::default()
    };
    let excess = response.try_encoded_len().unwrap() as usize - MAX_CONTROL_BYTES;
    response.payload.truncate(response.payload.len() - excess);
    assert_eq!(
        response.try_encoded_len().unwrap() as usize,
        MAX_CONTROL_BYTES
    );
    check_action_response(&response).unwrap();
    response.payload.push(0);
    assert_eq!(
        check_action_response(&response).unwrap_err().code,
        ErrorCode::ResourceExhausted
    );
}

#[test]
fn action_names_are_bounded_utf8_bytes_without_site_specific_dispatch() {
    let mut request = ActionRequest::default();
    assert_eq!(
        check_action_request(&request).unwrap_err().code,
        ErrorCode::InvalidArgument
    );
    for name in ["example.quote.v1", "example.start.v1", "other.action.v9"] {
        request.action = name.into();
        check_action_request(&request).unwrap();
    }
    request.action = "é".repeat(MAX_ACTION_NAME_BYTES / 2);
    check_action_request(&request).unwrap();
    request.action.push('x');
    assert_eq!(
        check_action_request(&request).unwrap_err().code,
        ErrorCode::InvalidArgument
    );
}

#[test]
fn manifest_metadata_is_bounded_utf8() {
    let mut manifest = Manifest {
        protocol_version: PROTOCOL_VERSION,
        plugin_id: "example.provider".into(),
        artifact: "rev-1".into(),
        capabilities: vec!["discover".into()],
        instance_id: "instance-1".into(),
        metadata: br#"{"view":{"id":"example","short_code":"ex"}}"#.to_vec(),
        ..Default::default()
    };
    check_manifest(&manifest).unwrap();
    manifest.metadata = vec![0xff];
    assert_eq!(
        check_manifest(&manifest).unwrap_err().code,
        ErrorCode::InvalidArgument
    );
    manifest.metadata = vec![b'a'; MAX_MANIFEST_METADATA_BYTES + 1];
    assert_eq!(
        check_manifest(&manifest).unwrap_err().code,
        ErrorCode::ResourceExhausted
    );
}

#[test]
fn action_is_an_explicit_unique_manifest_capability() {
    let mut manifest = Manifest {
        protocol_version: PROTOCOL_VERSION,
        plugin_id: "action-fixture".into(),
        artifact: "fixture-v1".into(),
        instance_id: "action-instance".into(),
        capabilities: ["discover", "resolve", "read", "action"]
            .map(str::to_owned)
            .into(),
        ..Default::default()
    };
    check_manifest(&manifest).unwrap();
    manifest.capabilities = vec!["action".into()];
    check_manifest(&manifest).unwrap();
    manifest.capabilities.push("action".into());
    assert_eq!(
        check_manifest(&manifest).unwrap_err().code,
        ErrorCode::InvalidArgument
    );
    manifest.capabilities = vec!["resolve-paid".into()];
    assert_eq!(
        check_manifest(&manifest).unwrap_err().code,
        ErrorCode::InvalidArgument
    );
}
