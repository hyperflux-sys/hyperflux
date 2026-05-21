use x264_common::{EncodeRequest, build_request, parse_request};

#[test]
fn request_normalization_matches_driver_defaults() {
    let req = EncodeRequest {
        request_id: 11,
        width: 353,
        height: 289,
        frames: 4,
        qp: 26,
        search_range: 16,
        seed: 1,
        submit_tsc: 7,
        flags: 0,
    };
    let parsed = parse_request(&build_request(req)).unwrap();
    assert_eq!(parsed.width, 352);
    assert_eq!(parsed.height, 288);
    assert_eq!(parsed.frames, 4);
}
