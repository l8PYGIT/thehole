use serde_json::json;
use zurvan_config::{
    CompatSource, OutboundConfig, convert_compat_json, parse_share_uri, to_share_uri,
};

const SPLIT: &str = r#"
type = "vless"
tag = "split"
server = "192.0.2.1"
server_port = 7443
uuid = "550e8400-e29b-41d4-a716-446655440000"
[transport]
type = "xhttp"
mode = "stream-up"
host = "up.test"
path = "/up"
x_padding_bytes = "150-900"
[transport.xmux]
max_connections = 1
c_max_reuse_times = "64-128"
h_max_request_times = 600
h_max_reusable_secs = "1200-2400"
[transport.download_settings]
server = "192.0.2.2"
server_port = 8443
path = "/down"
host = "down.test"
x_padding_bytes = "180-800"
[transport.download_settings.xmux]
max_concurrency = "4-8"
c_max_reuse_times = 32
h_max_request_times = "400-700"
h_max_reusable_secs = 900
[transport.download_settings.tls]
enabled = true
server_name = "edge.test"
"#;

#[test]
fn split_xhttp_toml_and_uri_preserve_each_leg() {
    let outbound: OutboundConfig = toml::from_str(SPLIT).unwrap();
    let uri = to_share_uri(&outbound).unwrap();
    assert!(uri.contains("xPaddingBytes") && uri.contains("maxConcurrency"));
    let parsed = parse_share_uri(&uri).unwrap();
    let actual = serde_json::to_value(parsed).unwrap();
    let before = serde_json::to_value(outbound).unwrap();
    assert_eq!(actual["transport"], before["transport"]);
    assert_eq!(actual["transport"]["x_padding_bytes"], "150-900");
    let download = &actual["transport"]["download_settings"];
    assert_eq!(download["x_padding_bytes"], "180-800");
    assert_eq!(download["xmux"]["max_concurrency"], "4-8");
}

#[test]
fn split_xhttp_rejects_bad_ranges_on_either_leg() {
    toml::from_str::<OutboundConfig>(&SPLIT.replace("4-8", "0")).unwrap();
    for bad in ["0", "55-44", "2-4097", "1-2-3", "-2", "abc"] {
        for valid in ["150-900", "180-800", "4-8", "64-128"] {
            if matches!(bad, "2-4097" | "0") && matches!(valid, "4-8" | "64-128") {
                continue;
            }
            assert!(toml::from_str::<OutboundConfig>(&SPLIT.replace(valid, bad)).is_err());
        }
    }
}

#[test]
fn split_xhttp_xray_and_uri_preserve_nested_options() {
    let x = json!({"outbounds": [{
        "protocol": "vless", "tag": "pair",
        "settings": {"vnext": [{"address": "192.0.2.1", "port": 7443,
            "users": [{"id":"550e8400-e29b-41d4-a716-446655440000"}]}]},
        "streamSettings": {"network": "xhttp", "xhttpSettings": {"path": "/send", "mode": "stream-up",
            "extra": {"xmux":{"maxConnections": 1}, "xPaddingBytes": "120-800",
                "downloadSettings":{"address": "192.0.2.2", "port":8443, "network":"xhttp",
                    "xhttpSettings":{"path": "/fetch", "xPaddingBytes":"200-600",
                    "xmux":{"maxConcurrency":"4-8", "hMaxRequestTimes": 512}}}}}}
    }]});
    let converted = convert_compat_json(&x.to_string(), CompatSource::XrayCore).unwrap();
    let uri = to_share_uri(&converted.config.outbounds[0]).unwrap();
    let parsed = serde_json::to_value(parse_share_uri(&uri).unwrap()).unwrap();
    let up = &parsed["transport"];
    assert_eq!(up["x_padding_bytes"], "120-800");
    assert_eq!(up["xmux"]["max_connections"], 1);
    let down = &up["download_settings"];
    assert_eq!(down["x_padding_bytes"], "200-600");
    assert_eq!(down["xmux"]["max_concurrency"], "4-8");
    assert_eq!(down["xmux"]["h_max_request_times"], 512);
    assert!(parse_share_uri(&uri.replace("4-8", "9-4")).is_err());
}
