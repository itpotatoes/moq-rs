//! Exercise the real role capture and schedule closure without a transport.
use super::*;
use moq_transport::i1::gate::Poll;

impl Role {
    pub(crate) fn joined_setup(&self, v: Option<u8>) -> Result<Setup> {
        Setup::for_peer(&self.plan, v)
    }

    pub(crate) async fn joined_schedule(&mut self, cut: Option<u64>) -> Result<()> {
        let p = self.plan.clone();
        if let Some(b) = self.barrier.take() {
            if self.role == "shared" {
                let tracks = Arc::new(Mutex::new(checked(Tracks::i2(p.run))?));
                let barrier = Arc::try_unwrap(b).map_err(|_| anyhow!("shared barrier"))?;
                controller::source(p, self.sink.clone(), tracks, Some(barrier)).await?;
            } else {
                self.joined_relay(&b).await?;
            }
        } else {
            // Deterministic sample times as in w8_d2_real_stamps. The injected
            // schedule is paced on the launch epoch, including its final fence.
            let n = cut.map_or(p.count(), |us| (us * 30 / 1_000_000) as usize);
            if self.role.starts_with('v') {
                let v = viewer(self.role)?;
                for i in 0..n {
                    until(p.due(i)).await;
                    p.generation(&self.sink, v, "report", i, p.due(i));
                }
            } else if self.hub.is_none() {
                for j in 0..3*n {
                    let at = p.t0 + j as u64 * 1_000_000 / 90;
                    until(at).await;
                    if j % 3 == 0 {
                        p.generation(&self.sink, None, "picture", j/3, at);
                    }
                    p.generation(&self.sink, None, "tick", j, at);
                }
            }
            until(cut.map_or(p.due(p.count()) + 450_000, |delta| p.t0 + delta)).await;
        }
        self.schedule_close(cut.is_none());
        Ok(())
    }

    // The synthetic relay delivers a visible reader and a strict partial
    // payload to the real barrier. poll_b must cancel v1 before any prefix.
    async fn joined_relay(&self, b: &Barrier) -> Result<()> {
        let p = &self.plan;
        let tier = checked(p.row(3))?.layers(3).next().context("first tier")?;
        let selected = checked(p.row(4))?.layers(4).next().context("v1 tier")?;
        let mut hub = checked(d::Fanout::new(p.clone(), self.sink.clone()))?;
        let v1 = checked(hub.viewer(1))?;
        let install = self.sink.record(now(), json!({"kind":"JoinedInstall","tier":selected}));
        checked(v1.lock().unwrap().install(|_| Ok(d::Binding {
            tier: selected, request: 2 * selected as u64, alias: 2 * selected as u64,
            incarnation: 1, client_session: 1, relay_session: 2, lower: (0,0), install,
        })))?;
        for j in 0..3*p.count() {
            let i = j/3;
            let tick = wire::Media {tier:0, index:j, t0:p.t0, length:wire::tick_len(j)};
            until(tick.scheduled()).await;
            if j%3 == 0 {
                for v in 0..3 {
                    if v==1 && i>4 { continue; }
                    checked(checked(hub.viewer(v))?.lock().unwrap().scheduled(i))?;
                }
            }
            let read = |index| {
                let at = self.sink.now();
                let complete = self.sink.record(at, json!({"kind":"JoinedRead","index":index}));
                d::Read {work:Value::Null, stream:1, complete, complete_us:at}
            };
            let mut viewers = Vec::new();
            let pending = checked(hub.tick(j,checked(tick.encode(tick.scheduled()))?,j as u64,j as u64,
                read(j), |v,_,_| {viewers.push(v);Ok(())}))?;
            for (v, finish) in pending.into_iter().enumerate() {
                if finish { checked(checked(hub.viewer(v as u8))?.lock().unwrap().finish_anchor(i))?; }
            }
            if j>12 { ensure!(viewers == [0,2], "sibling stream"); }
            if j == 9 {
                let key = (3,tier);
                let n = p.table()[&key];
                let bytes = checked(wire::Media{tier,index:3,t0:p.t0,length:n}.encode(p.due(3)))?;
                b.signal(key, None)?;
                let partial = bytes.slice(..n-1);
                ensure!(partial.len() > 32, "header only");
                self.sink.record(now(),json!({"kind":"JoinedPartial","size":n,"read":partial.len()}));
                b.signal(key, Some(partial.len()))?;
            }
            if j == 12 {
                let key = (4,selected);
                let obj = wire::Media{tier:selected,index:4,t0:p.t0,length:p.table()[&key]};
                checked(hub.visual(key,checked(obj.encode(p.due(4)))?,0,0,read(4)))?;
                let mut state = v1.lock().unwrap();
                let id = (key,1);
                ensure!(state.work(id).is_some(), "missing v1 admission");
                let cancelled = checked(state.poll_b(id, Poll::Open, |_,_| d::PollResult::Acquired(44),
                    |opened| if opened==id {Ok(())} else {Err("foreign cancellation")}))?;
                ensure!(cancelled && state.jobs() == 0, "v1 still active");
                checked(state.poll(id, Poll::Prefix, |_,_| panic!("prefix after cancellation")))?;
            }
        }
        until(p.due(p.count())+450_000).await;
        Ok(())
    }
}
