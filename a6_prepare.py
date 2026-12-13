"""Reproduce the local, observation-only Quinn patch from the offline cargo cache."""
from hashlib import sha256
from pathlib import Path
import tarfile

base = Path(__file__).resolve().parent
name = 'quinn-proto-0.11.13'
root = base / 'target' / name
crate, = (Path.home()/'.cargo/registry/cache').glob('*/'+name+'.crate')
assert sha256(crate.read_bytes()).hexdigest() == 'f1906b49b0c3bc04b5fe5d86a77925ae6524a19b816ae38ce1e426255f1d8a31'
assert not root.exists()
with tarfile.open(crate) as archive:
    archive.extractall(root.parent, filter='data')

def edit(path, before, after):
    file = root / 'src/connection' / path
    data = file.read_text()
    assert data.count(before)==1, before
    file.write_text(data.replace(before, after))

edit('streams/state.rs', 'pub struct StreamsState {', '''pub struct StreamsState {
    pub(crate) local_uni: usize,
    pub(crate) peak_uni: usize,
    pub(crate) refused_opens: usize,''')
edit('streams/state.rs', 'send_streams: 0,', '''send_streams: 0,
            local_uni: 0, peak_uni: 0, refused_opens: 0,''')
edit('streams/state.rs','self.send_streams -= 1;', '''if id.dir() == Dir::Uni && id.initiator() == self.side {
                self.local_uni -= 1;
            }
            self.send_streams -= 1;''')
edit('streams/mod.rs','if self.state.next[dir as usize] >= self.state.max[dir as usize] {',
    '''if self.state.next[dir as usize] >= self.state.max[dir as usize] {
            self.state.refused_opens += 1;''')
edit('streams/mod.rs', 'self.state.next[dir as usize] += 1;', '''if dir == Dir::Uni {
            self.state.local_uni += 1;
            self.state.peak_uni = self.state.peak_uni.max(self.state.local_uni);
        }
        self.state.next[dir as usize] += 1;''')
edit('stats.rs', 'pub struct ConnectionStats {', '''pub struct ConnectionStats {
    /// A6 local and remote initial limits (uni then bi), peak locally initiated uni, credit refusals.
    pub a6: [u64; 6],''')
edit('mod.rs','let mut stats = self.stats;', '''let mut stats = self.stats;
        stats.a6 = [self.config.max_concurrent_uni_streams.into(),
            self.config.max_concurrent_bidi_streams.into(),
            self.peer_params.initial_max_streams_uni.into(),
            self.peer_params.initial_max_streams_bidi.into(),
            self.streams.peak_uni as u64, self.streams.refused_opens as u64];''')
