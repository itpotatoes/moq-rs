//! Lossless, internal queue frames. The wire and retained JSONL never change.
//! A line outside the templates (including any additional field) stays
//! verbatim. A binary frame always occupies less space than the original.
use super::*;
use std::sync::LazyLock;

static FORMS: LazyLock<Vec<(String,Value)>> = LazyLock::new(||
    serde_json::from_str(include_str!("queue.json")).expect("queue forms"));
static INDEX: LazyLock<BTreeMap<&'static str,Vec<usize>>> = LazyLock::new(||{
    let mut map = BTreeMap::new();
    for (i,(name,_)) in FORMS.iter().enumerate(){
        map.entry(name.as_str()).or_insert_with(Vec::new).push(i);
    }
    map
});

fn digit(x:u8)->Option<u8>{
    match x { b'0'..=b'9'=>Some(x-b'0'), b'a'..=b'f'=>Some(x-b'a'+10), _=>None }
}

fn pack(form:&Value,x:&Value,buf:&mut Vec<u8>)->Option<()>{
    match (form,x) {
        (Value::Number(size),_)=>{
            let n=x.as_u64()?;
            let size=size.as_u64()? as usize;
            if size<8 && n>>(8*size)!=0{return None;}
            buf.extend_from_slice(&n.to_le_bytes()[..size]);
        }
        (Value::Bool(_),Value::Bool(v))=>buf.push(*v as u8),
        (Value::Object(a),Value::Object(b)) if a.len()==b.len()=>{
            for (key,f) in a {pack(f,b.get(key)?,buf)?;}
        }
        (Value::Array(a),Value::Array(b)) if a.len()==b.len()=>{
            for (f,v) in a.iter().zip(b){pack(f,v,buf)?;}
        }
        (Value::String(s),Value::String(v)) if s.starts_with('#')=>{
            if v.len()%2!=0 || v.len()/2>s[1..].parse::<usize>().ok()? {return None;}
            buf.extend_from_slice(&((v.len()/2) as u16).to_le_bytes());
            for pair in v.as_bytes().chunks_exact(2){buf.push(digit(pair[0])?*16+digit(pair[1])?);}
        }
        (Value::String(s),Value::String(v)) if s.starts_with('$')=>{
            if v.len()>s[1..].parse::<usize>().ok()? {return None;}
            buf.push(v.len() as u8);
            buf.extend_from_slice(v.as_bytes());
        }
        _ if form==x=>(),
        _=>return None
    }
    Some(())
}

pub(super) fn frame(row:&Value)->Option<Vec<u8>>{
    let alternatives=INDEX.get(row[2].as_str()?)?;
    let mut buf=Vec::with_capacity(192);
    for &id in alternatives{
        buf.clear();
        buf.extend_from_slice(&[255,0,0,u8::try_from(id).ok()?]);
        buf.extend_from_slice(&u32::try_from(row[0].as_u64()?).ok()?.to_le_bytes());
        buf.extend_from_slice(&row[1].as_u64()?.to_le_bytes());
        if pack(&FORMS[id].1,&row[4],&mut buf).is_some(){
            let len=u16::try_from(buf.len()).ok()?;
            buf[1..3].copy_from_slice(&len.to_le_bytes());
            return Some(buf);
        }
    }
    None
}

fn unpack(form:&mut Value,bytes:&mut &[u8])->Option<()>{
    use std::io::Read;
    match form {
        Value::Number(n)=>{
            let mut word=[0;8];
            bytes.read_exact(&mut word[..n.as_u64()? as usize]).ok()?;
            *form=Value::from(u64::from_le_bytes(word));
        }
        Value::Bool(v)=>*v=match bytes.split_off_first()?{0=>false,1=>true,_=>return None},
        Value::Object(obj)=>for f in obj.values_mut(){unpack(f,bytes)?;},
        Value::Array(list)=>for f in list{unpack(f,bytes)?;},
        Value::String(s) if s.starts_with('#')=>{
            let size=u16::from_le_bytes(bytes.split_off(..2)?.try_into().ok()?) as usize;
            s.clear();
            const HEX:&[u8]=b"0123456789abcdef";
            for b in bytes.split_off(..size)?{
                s.push(HEX[(b>>4) as usize] as char);
                s.push(HEX[(b&15) as usize] as char);
            }
        }
        Value::String(s) if s.starts_with('$')=>{
            let size=*bytes.split_off_first()? as usize;
            *s=std::str::from_utf8(bytes.split_off(..size)?).ok()?.into();
        }
        _=>()
    }
    Some(())
}

fn restore(frame:&[u8],role:&str)->Option<Vec<u8>>{
    let (kind,form)=FORMS.get(*frame.get(3)? as usize)?;
    let seq=u32::from_le_bytes(frame.get(4..8)?.try_into().ok()?);
    let at=u64::from_le_bytes(frame.get(8..16)?.try_into().ok()?);
    let mut fields=form.clone();
    let mut tail=&frame[16..];
    unpack(&mut fields,&mut tail)?;
    tail.is_empty().then(||encode(&json!([seq,at,kind,role,fields])))
}

/// Up to one incomplete frame plus a new slot, even on a split length.
pub(super) fn drain<H:Hash,const W:usize>(c:&mut Consumer<H>,bytes:&mut Vec<u8>,role:&str)->Result<()>{
    let mut offset=0;
    while offset<bytes.len(){
        let data=&bytes[offset..];
        if data[0]==255 {
            if data.len()<3{break;}
            let len=u16::from_le_bytes([data[1],data[2]]) as usize;
            if !(16..=W).contains(&len){return Err("queue length");}
            if data.len()<len{break;}
            let raw=restore(&data[..len],role).ok_or("queue encoding")?;
            if raw.len()>W{return Err("record width");}
            c.record(&raw)?;
            offset+=len;
        }else if let Some(end)=data.iter().position(|&b|b==b'\n'){
            if end>=W{return Err("record width");}
            c.record(&data[..=end])?;
            offset+=end+1;
        }else{break;}
    }
    bytes.drain(..offset);
    if bytes.len()>=W{return Err("partial record width");}
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn widest(form:&Value)->Value{
        match form {
            Value::Number(n)=>json!(u64::MAX>>(64-8*n.as_u64().unwrap())),
            Value::String(s) if s.starts_with('#')=>json!("fb".repeat(s[1..].parse().unwrap())),
            Value::String(s) if s.starts_with('$')=>json!("x".repeat(s[1..].parse().unwrap())),
            Value::Object(obj)=>Value::Object(obj.iter().map(|(k,v)|(k.clone(),widest(v))).collect()),
            Value::Array(list)=>Value::Array(list.iter().map(widest).collect()),
            other=>other.clone()
        }
    }

    #[test]
    fn lossless_frames(){
        let widths=[429,437,410,73,66,38,59,47,99,96,149,40,76,62,70,45,48,56,41,35,79,29,29,29,30,55,71,166,52,60,39,141,64];
        assert_eq!(FORMS.len(),widths.len());
        for ((name,form),size) in FORMS.iter().zip(widths){
            let mut entry=json!([2097152,u64::MAX,name,"relay",widest(form)]);
            let compact=frame(&entry).expect("full template");
            assert_eq!(compact.len(),size,"queue ceiling {name}");
            assert!(encode(&entry).len()<=1792,"canonical width {name}");
            assert_eq!(restore(&compact,"relay").unwrap(),encode(&entry),"round trip {name}");
            entry[4]["new_field"]=json!(1);
            assert!(frame(&entry).is_none(),"lossless fallback");
        }
        let mut row=json!([1,0,"i2_tail","relay",{"observer":5,"data":"0A"}]);
        assert!(frame(&row).is_none());
        row[4]["data"]=json!("00");
        assert!(frame(&row).is_some());
    }

    #[test]
    fn control_frames(){
        for uni in [false,true] {
            for count in [256,257,1023,1024,16383,16384] {
                let mut row=json!([2097152,u64::MAX,"sub_task","shared",{
                    "action":"free","connection":3,"count":count,"id":u64::MAX,
                    "peer":65535,"session":u64::MAX,"uni":uni}]);
                let free=frame(&row).unwrap();
                assert_eq!(free.len(),38);
                assert_eq!(restore(&free,"shared").unwrap(),encode(&row));
                assert!(encode(&row).len()<=180);
                row[4]["action"]=json!("birth");
                row[4]["work"]=json!("x".repeat(20));
                let birth=frame(&row).unwrap();
                assert_eq!(birth.len(),59);
                assert_eq!(restore(&birth,"shared").unwrap(),encode(&row));
                row[4]["extra"]=json!(1);
                assert!(frame(&row).is_none());
            }
        }
    }

    #[test]
    fn combined_shutdown(){
        // All release waves are simultaneous. Include both media and
        // terminal batches, with no consumer progress and full-width slack.
        let (tx,_rx)=mpsc::sync_channel(QUEUE+1);
        let mut state=State::<1792>{budget:935<<20,..Default::default()}; // RECORD 22 concurrent relay share
        for (id,n) in [(0,4*5462),(1,4*1350),(2,4*5462),(3,11816),(4,3360),
                (5,4*(16384+1024)),(7,3*11816),(8,3*11817),(10,3*13076),
                (14,3*11817),(16,3*11817),(17,11816),(15,3*13076),
                (18,13080),(19,13080),(20,13080),(21,136),(22,136),(23,136),(24,136),
                (27,3*(11816+160)),(29,13080),(32,160)]{
            let (kind,shape)=&FORMS[id];
            let mut row=widest(shape);
            row["kind"]=json!(kind);
            row["at"]=json!(u64::MAX);
            for _ in 0..n{state.put(&tx,"relay",2097152,row.clone());}
        }
        // 4 meter summaries per session, socket bins, dispatch, control,
        // owners and shutdown. Price untemplated lines at full width.
        let mut large=json!({"kind":"shutdown","at":u64::MAX,"pad":""});
        let framing=encode(&json!([442537,u64::MAX,"shutdown","relay",{"pad":""}])).len();
        large["pad"]=json!("x".repeat(1792-framing));
        for _ in 0..4*(4+456+256+128+64)+256+32{
            state.put(&tx,"relay",2097152,large.clone());
        }
        println!("relay rows={} canonical={} queue={} slots={}",state.n,state.encoded,state.bytes,state.high);
        assert_eq!(state.n,458849);
        assert!(state.loss.is_none(),"bounded wave lost");
        assert_eq!(state.bytes,57878507,"bounded byte census");
        assert_eq!(QUEUE-state.high,469,"bounded margin");
        // No drain credit. A full carry-in slot costs the same whether
        // placed before or after this byte-packed wave.
        for _ in 0..469 {state.put(&tx,"relay",2097152,large.clone());}
        assert!(state.loss.is_none(),"bounded carry-in");
        assert_eq!(state.high,QUEUE);
        state.put(&tx,"relay",2097152,large);
        assert!(state.loss.is_some(),"unbounded carry-in is not certified");
    }
}
