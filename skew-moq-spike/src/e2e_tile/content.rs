//! Read-only, hash-checked real content. This module never opens a pose file.
use anyhow::{ensure, Context, Result};
use bytes::Bytes;
use sha2::{Digest, Sha256};
use std::{collections::BTreeMap, path::Path};
use super::contract::{Arm, Catalogue, Track};

pub fn tracks(arm: Arm) -> Vec<Track> {
    let mut names=vec!["haptic".to_string(),"ctl".to_string(),"base".to_string()];
    match arm {
        Arm::T=>for q in [7,8] { for k in 0..16 { names.push(format!("t{k}-v{q}")); } },
        Arm::W=>names.extend(["w-v7".into(),"w-v8".into()]),
    }
    names.sort(); names.into_iter().map(|s|s.parse().unwrap()).collect()
}
pub struct Content {
    pub catalogue: Catalogue,
    pub catalogue_sha256: String,
    pub waveform_sha256: String,
    geometry: BTreeMap<Track,Vec<Bytes>>,
    pcm: Vec<u8>,
}
impl Content {
    pub fn load(root: &Path, expected_catalogue_sha256: &str, waveform: &Path, arm: Arm) -> Result<Self> {
        let (catalogue,catalogue_sha256)=Catalogue::read(root.join("catalogue/catalogue.json"))?;
        ensure!(catalogue_sha256==expected_catalogue_sha256,"catalogue hash mismatch");
        let mut geometry=BTreeMap::new();
        for track in tracks(arm).into_iter().filter(|t| !matches!(t.as_str(),"ctl"|"haptic")) {
            let mut frames=Vec::with_capacity(300);
            for frame in 0..300 {
                let descriptor=catalogue.payload(frame,&track)?;
                let path=root.join(&descriptor.path); // absolute W input descriptors remain absolute
                let bytes=std::fs::read(&path).with_context(||format!("read geometry {}",path.display()))?;
                ensure!(bytes.len() as u64==descriptor.bytes && format!("{:x}",Sha256::digest(&bytes))==descriptor.sha256,
                    "payload identity mismatch for {track}, content frame {frame}");
                frames.push(Bytes::from(bytes));
            }
            geometry.insert(track,frames);
        }
        let waveform_sha256=format!("{:x}",Sha256::digest(std::fs::read(waveform)?));
        let pcm=crate::load_haptic_pcm(waveform.to_str().context("waveform path is not UTF-8")?)?;
        ensure!(!pcm.is_empty(),"empty vibration waveform");
        Ok(Self { catalogue,catalogue_sha256,waveform_sha256,geometry,pcm })
    }
    /// Test support for `e2e_tile_pub`'s socket-free tests only (pa-fp r3; no
    /// caller outside `#[cfg(test)]` code): content assembled in memory from
    /// its parts instead of loaded and hash-checked from a content root.
    #[doc(hidden)]
    pub fn from_parts_for_test(catalogue: Catalogue, catalogue_sha256: String, waveform_sha256: String,
        geometry: BTreeMap<Track,Vec<Bytes>>, pcm: Vec<u8>) -> Self {
        Self { catalogue,catalogue_sha256,waveform_sha256,geometry,pcm }
    }
    pub fn payload(&self,track:&Track,index:u64)->Result<Bytes> {
        if track.as_str()=="haptic" {
            Ok(Bytes::from(crate::pcm_tick_payload(&self.pcm,index,crate::PCM_SAMPLE_RATE_HZ,90)?))
        } else {
            Ok(self.geometry.get(track).context("track has no geometry")?[index as usize%300].clone())
        }
    }
}
