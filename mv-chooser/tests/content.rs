use mv_chooser::*;
use std::sync::OnceLock;

const ROOT: &str = "/home/yjlee/Skew_offsync/work_20261201";
fn ladder() -> &'static content::Ladder {
    static METADATA: OnceLock<content::Ladder> = OnceLock::new();
    METADATA.get_or_init(|| {
        let read = |path:&str|std::fs::read(format!("{ROOT}/{path}")).unwrap();
        content::Ladder::validate(&read("w_density_ladder/ladder_objects.csv"),
            &read("w_density_layers_pack/objects.csv"),&read("w_density_ladder/manifest.json")).unwrap()
    })
}
#[test]
fn sha256_standard_short_and_multiple_block_vectors() {
    assert_eq!(sha256(b""),"e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855");
    assert_eq!(sha256(b"abc"),"ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad");
    assert_eq!(sha256(&vec![b'a';1000000]),"cdc76e5c9914fb9281a1c7e284d73e67f1809a48a497200e046d39ccc7112cd0");
}
#[test]
fn signed_metadata_and_anchors_even_odd_slices() {
    for b in [2,3] {
        let p=ladder().plan(b,0,120,250000,400000).unwrap();
        assert_eq!(p.objects.len(),720);
        let mut sum=0;
        for (j,o) in p.objects[..360].iter().enumerate() {
            assert_eq!(o.part.id,j as u32);
            assert_eq!(o.part.r,j as u64*1000000/90);
            assert!(matches!(o.part.w,208|210));
            assert_eq!(o.event,if j%3==0 {(j/3+1) as u32}else{0});
            sum+=o.part.w;
        }
        // 32000 samples at two bytes plus 360*32 bytes in headers.
        assert_eq!(sum,75520);
        for (i,frame) in p.objects[360..].chunks_exact(3).enumerate() {
            for (l,o) in frame.iter().enumerate() {
                let d=o.part;
                assert_eq!((d.id,d.i,d.layer,d.q),((360+3*i+l) as u32,i as u32,l as i8,0));
                assert_eq!(o.source_frame,Some(1+i as u32+150*(b%2)));
                assert_eq!(o.source_sha256.as_ref().unwrap().len(),64);
                assert_eq!(d.m,frame.iter().map(|x|x.part.n).sum::<u32>());
                assert_eq!((o.event,d.r),(p.objects[3*i].event,p.objects[3*i].part.r));
                assert_eq!(d.y,d.w);
                assert_eq!(o.release_us,1000*d.r.div_ceil(1000));
            }
        }
        assert!(p.objects.iter().any(|o|o.part.layer==2 && o.part.w>50000));
    }
}
#[test]
fn frame_subrange_preserves_identity_and_custom_expiry() {
    let p=ladder().plan(3,17,18,79000,400000).unwrap();
    assert_eq!(p.objects.len(),363);
    let o=&p.objects[362];
    // Frame 17 gives source 168 in odd blocks and canonical pc2 ID 413.
    assert_eq!((o.part.id,o.event,o.source_frame),(413,18,Some(168)));
    assert_eq!(o.part.expiry-o.part.r,79000);
}
#[test]
fn invalid_digest_block_bounds_and_expiry_rejected() {
    assert!(content::Ladder::validate(b"bad",b"",b"").is_err());
    assert!(ladder().plan(8,0,1,250000,400000).is_err());
    assert!(ladder().plan(2,1,1,250000,400000).is_err());
    assert!(ladder().plan(2,0,121,250000,400000).is_err());
    assert!(ladder().plan(2,1,120,u64::MAX,400000).is_err());
}
