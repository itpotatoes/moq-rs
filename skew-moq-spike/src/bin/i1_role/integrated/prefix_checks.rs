// The six-picture production prefix has one SUB subscriber and two fast
// viewers. Ticks are present in receipt counts, never in sub_validation.
fn prefix_validations(i:usize)->usize { prefix_visuals(0,i) }
fn prefix_receipts(viewer:usize,i:usize)->usize { prefix_visuals(viewer,i)+3*i+1 }
fn admitted_receipts(counts:&[usize;6])->usize { counts.iter().sum::<usize>()+16 }

fn prefix_admissions(rows:&[Value])->[[usize;6];3] {
    let mut admitted=[[0usize;6];3];
    for row in rows {
        let (viewer,picture)=match row["kind"].as_str(){
            Some("sub_admission")=>(0,&row["key"][0]),
            Some("Admission")=>{
                let key=&row["work"]["logical"];
                (key["viewer"].as_u64().unwrap() as usize,&key["index"])
            }
            _=>continue,
        };
        admitted[viewer][picture.as_u64().unwrap() as usize]+=1;
    }
    admitted
}

#[test]
fn observed_prefix_by_viewer() {
    let mut rows=vec![json!({"kind":"Join"})];
    let demand=[[8,8,8,6,6,6],[8,8,8,7,7,7],[8,8,8,7,7,7]];
    for (i,visuals) in [8,16,24,30,36,42].into_iter().enumerate(){
        assert_eq!(prefix_validations(i),visuals);
        for (v,view) in demand.iter().enumerate(){
            for tile in 0..view[i] {
                rows.push(if v==0{
                    json!({"kind":"sub_admission","key":[i,tile,0]})
                }else{
                    json!({"kind":"Admission","work":{"logical":{"viewer":v,"index":i,"tile":tile}}})
                });
            }
            assert_eq!(prefix_receipts(v,i),view[..=i].iter().sum::<usize>()+[1,4,7,10,13,16][i]);
        }
    }
    assert_eq!(prefix_admissions(&rows),demand);
    // Unique asymmetric probes distinguish the two equal fast-viewer totals.
    let fast=json!({"kind":"Admission","work":{"logical":{"viewer":2,"index":4}}});
    assert_eq!(prefix_admissions(&[fast]),[[0;6],[0;6],[0,0,0,0,1,0]]);
    assert_eq!(demand.map(|row|admitted_receipts(&row)),[58,61,61]);
}
