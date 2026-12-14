// Detached Quinn states only. Run against the I2 preparation.
use quinn_proto::ConnectionStats as Stats;
fn main() {
    Stats::i2_enable(||91);
    Stats::i2_probe();
    let (mut tails,overflow)=Stats::i2_disposals();
    assert_eq!((tails.len(),overflow),(1,0));
    let (id,at,rows,lost,_,_)=tails.pop().unwrap();
    assert_eq!((id,at,lost),(1,91,0));
    let tags:Vec<_>=rows.iter().map(|r|r[2]).collect();
    assert_eq!(tags[0],12);
    assert!(tags.contains(&10));
    assert_eq!(tags.iter().filter(|&&x|x==6).count(),3);
    for tag in [6,7,8,9]{
        assert!(rows.iter().any(|r|r[2..6]==[tag,10,0,90]),"missing tag {tag}");
    }
    assert!(Stats::i2_disposals().0.is_empty());
    for _ in 0..5 {Stats::i2_probe();}
    assert_eq!(Stats::i2_disposals().1,1);
}
