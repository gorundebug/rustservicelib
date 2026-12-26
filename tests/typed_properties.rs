use serde_json::json;
use servicelib::runtime::config::Properties;

#[test]
fn typed_arbitrary_values_and_nanosecond_duration() {
    let properties: Properties = serde_json::from_value(json!({"large":u64::MAX,"custom":{"sequence":[true,null,3,"hello"],"delay":"250us"},"millis":0.125})).unwrap();
    assert_eq!(properties.uint64("large").unwrap(), Some(u64::MAX));
    assert_eq!(properties.int("missing").unwrap(), None);
    let nested = properties.object("custom").unwrap().unwrap();
    assert_eq!(nested.duration("delay").unwrap(), Some(250000));
    assert_eq!(properties.duration("millis").unwrap(), Some(125000));
    let sequence = nested.array("sequence").unwrap().unwrap();
    assert!(sequence[0].bool().unwrap());
    assert!(sequence[1].is_null());
    assert!(sequence[3].int().is_err());
    let restored: Properties =
        serde_json::from_str(&serde_json::to_string(&properties).unwrap()).unwrap();
    assert_eq!(properties, restored);
}
#[test]
fn invalid_values_are_not_missing() {
    let p:Properties=serde_json::from_value(json!({"null":null,"fraction":1.5,"negative":-1,"quoted":"12","overflow":256,"tooFine":"0.1ns"})).unwrap();
    assert!(p.has("null") && p.is_null("null"));
    assert!(p.int("null").is_err());
    assert!(p.int("fraction").is_err());
    assert!(p.uint("negative").is_err());
    assert!(p.int("quoted").is_err());
    assert!(p.uint8("overflow").is_err());
    assert!(p.duration("tooFine").is_err());
}
