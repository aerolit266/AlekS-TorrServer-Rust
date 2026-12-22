use std::sync::{Arc,atomic::{AtomicUsize,Ordering}};
struct Budget{cap:usize,used:AtomicUsize}
struct Lease{budget:Arc<Budget>,n:usize}
impl Budget{fn reserve(self:&Arc<Self>,n:usize)->Option<Lease>{self.used.fetch_update(Ordering::AcqRel,Ordering::Acquire,|v|v.checked_add(n).filter(|x|*x<=self.cap)).ok()?;Some(Lease{budget:self.clone(),n})}}
impl Drop for Lease{fn drop(&mut self){self.budget.used.fetch_sub(self.n,Ordering::AcqRel);}}
#[test]fn shared(){let b=Arc::new(Budget{cap:1024,used:AtomicUsize::new(0)});let a=b.reserve(768).unwrap();assert!(b.reserve(257).is_none());let c=b.reserve(256).unwrap();drop(a);assert!(b.reserve(768).is_some());drop(c);assert_eq!(b.used.load(Ordering::Acquire),0);}
#[test]fn concurrent(){let b=Arc::new(Budget{cap:4096,used:AtomicUsize::new(0)});let mut hs=vec![];for _ in 0..8{let b=b.clone();hs.push(std::thread::spawn(move||{for _ in 0..10000{if let Some(l)=b.reserve(1024){assert!(b.used.load(Ordering::Acquire)<=4096);std::thread::yield_now();drop(l);}}}));}for h in hs{h.join().unwrap();}assert_eq!(b.used.load(Ordering::Acquire),0);}
#[test]fn overflow(){let b=Arc::new(Budget{cap:usize::MAX,used:AtomicUsize::new(0)});let _l=b.reserve(usize::MAX).unwrap();assert!(b.reserve(1).is_none());}
use std::collections::BTreeMap;
struct Block{bytes:Box<[u8]>,_lease:Lease}
#[cfg(test)]
struct Core{budget:Arc<Budget>,map:BTreeMap<u64,Arc<Block>>,pos:u64}
#[cfg(test)]
impl Core{fn get(&self,id:u64)->Option<Arc<Block>>{self.map.get(&id).cloned()}fn put(&mut self,id:u64,bytes:&[u8])->bool{if self.map.contains_key(&id){return true}if bytes.len()>self.budget.cap{return false}let lease=loop{if let Some(l)=self.budget.reserve(bytes.len()){break l}let victim=self.map.iter().filter(|(_,b)|Arc::strong_count(b)==1).max_by_key(|&(&k,_)|(k<self.pos.saturating_sub(2),k.abs_diff(self.pos))).map(|(&k,_)|k);match victim{Some(k)=>{self.map.remove(&k);},None=>return false}};self.map.insert(id,Arc::new(Block{bytes:bytes.into(),_lease:lease}));true}}
#[test]fn global_payload(){let b=Arc::new(Budget{cap:8192,used:AtomicUsize::new(0)});let mut a=Core{budget:b.clone(),map:BTreeMap::new(),pos:0};let mut c=Core{budget:b.clone(),map:BTreeMap::new(),pos:0};assert!(a.put(0,&[1;4096]));assert!(c.put(0,&[2;4096]));let pin=a.get(0).unwrap();assert!(!a.put(1,&[3;4096]));drop(a);assert_eq!(b.used.load(Ordering::Acquire),8192);assert_eq!(pin.bytes[0],1);drop(pin);assert!(c.put(1,&[3;4096]));drop(c);assert_eq!(b.used.load(Ordering::Acquire),0);}
#[test]fn rolling(){let b=Arc::new(Budget{cap:4096,used:AtomicUsize::new(0)});let mut c=Core{budget:b.clone(),map:BTreeMap::new(),pos:0};for i in 0..10000{c.pos=i;assert!(c.put(i,&[7;1024]));assert!(b.used.load(Ordering::Acquire)<=4096);assert_eq!(c.get(i).unwrap().bytes[0],7);}drop(c);assert_eq!(b.used.load(Ordering::Acquire),0);}
use librqbit::{ManagedTorrentShared,TorrentMetadata,storage::{StorageFactory,StorageFactoryExt,TorrentStorage,BoxStorageFactory,filesystem::FilesystemStorageFactory}};
use std::{path::Path,any::TypeId,io::IoSlice};
use librqbit_core::lengths::ValidPieceIndex;
#[derive(Clone)]
pub struct Factory { budget: Arc<Budget> }
impl Factory { pub fn new(cap:usize)->Self{Self{budget:Arc::new(Budget{cap,used:AtomicUsize::new(0)})}} }
pub struct Adapter { inner:Box<dyn TorrentStorage>, cache:std::sync::RwLock<BTreeMap<(usize,u64,usize),Block>>, budget:Arc<Budget> }
impl StorageFactory for Factory {
 type Storage=Adapter;
 fn create(&self,s:&ManagedTorrentShared,m:&TorrentMetadata)->anyhow::Result<Adapter>{Ok(Adapter{inner:Box::new(FilesystemStorageFactory::default().create(s,m)?),cache:std::sync::RwLock::new(BTreeMap::new()),budget:self.budget.clone()})}
 fn clone_box(&self)->BoxStorageFactory{self.clone().boxed()}
 fn is_type_id(&self,id:TypeId)->bool{FilesystemStorageFactory::default().is_type_id(id)}
}
impl TorrentStorage for Adapter {
 fn init(&mut self,s:&ManagedTorrentShared,m:&TorrentMetadata)->anyhow::Result<()>{self.inner.init(s,m)}
 fn pread_exact(&self,f:usize,o:u64,b:&mut[u8])->anyhow::Result<()>{
 let key=(f,o,b.len());
 if let Some(v)=self.cache.read().unwrap().get(&key){b.copy_from_slice(&v.bytes);return Ok(())} let mut c=self.cache.write().unwrap();
 if let Some(v)=c.get(&key){b.copy_from_slice(&v.bytes);return Ok(())}
 self.inner.pread_exact(f,o,b)?;
 if !b.is_empty() && b.len()<=self.budget.cap {
 let lease=loop{if let Some(l)=self.budget.reserve(b.len()){break Some(l)}if c.pop_first().is_none(){break None}};
 if let Some(l)=lease{c.insert(key,Block{bytes:b.into(),_lease:l});}}
 Ok(())}
 fn pwrite_all(&self,f:usize,o:u64,b:&[u8])->anyhow::Result<()>{let mut c=self.cache.write().unwrap();c.retain(|&(id,start,len),_|id!=f||start.saturating_add(len as u64)<=o||start>=o.saturating_add(b.len() as u64));self.inner.pwrite_all(f,o,b)}
 fn pwrite_all_vectored(&self,f:usize,o:u64,b:[IoSlice<'_>;2])->anyhow::Result<usize>{let mut c=self.cache.write().unwrap();c.retain(|&(id,_,_),_|id!=f);self.inner.pwrite_all_vectored(f,o,b)}
 fn remove_file(&self,f:usize,p:&Path)->anyhow::Result<()>{let mut c=self.cache.write().unwrap();c.retain(|&(id,_,_),_|id!=f);self.inner.remove_file(f,p)}
 fn ensure_file_length(&self,f:usize,n:u64)->anyhow::Result<()>{let mut c=self.cache.write().unwrap();c.retain(|&(id,_,_),_|id!=f);self.inner.ensure_file_length(f,n)}
 fn remove_directory_if_empty(&self,p:&Path)->anyhow::Result<()>{self.inner.remove_directory_if_empty(p)}
 fn take(&self)->anyhow::Result<Box<dyn TorrentStorage>>{let mut c=self.cache.write().unwrap();c.clear();Ok(Box::new(Self{inner:self.inner.take()?,cache:std::sync::RwLock::new(BTreeMap::new()),budget:self.budget.clone()}))}
 fn on_piece_completed(&self,p:ValidPieceIndex)->anyhow::Result<()>{self.inner.on_piece_completed(p)}
}
#[cfg(test)]
mod adapter_tests {
 use std::sync::Mutex;
 use super::*;
 struct Mem(Mutex<Vec<u8>>);
 impl TorrentStorage for Mem {
 fn init(&mut self,_:&ManagedTorrentShared,_:&TorrentMetadata)->anyhow::Result<()>{Ok(())}
 fn pread_exact(&self,_:usize,o:u64,b:&mut[u8])->anyhow::Result<()>{let m=self.0.lock().unwrap();b.copy_from_slice(m.get(o as usize..o as usize+b.len()).ok_or_else(||anyhow::anyhow!("EOF"))?);Ok(())}
 fn pwrite_all(&self,_:usize,o:u64,b:&[u8])->anyhow::Result<()>{self.0.lock().unwrap()[o as usize..o as usize+b.len()].copy_from_slice(b);Ok(())}
 fn remove_file(&self,_:usize,_:&Path)->anyhow::Result<()>{Ok(())}
 fn remove_directory_if_empty(&self,_:&Path)->anyhow::Result<()>{Ok(())}
 fn ensure_file_length(&self,_:usize,n:u64)->anyhow::Result<()>{self.0.lock().unwrap().resize(n as usize,0);Ok(())}
 fn take(&self)->anyhow::Result<Box<dyn TorrentStorage>>{Ok(Box::new(Mem(Mutex::new(std::mem::take(&mut *self.0.lock().unwrap())))))}
 }
 fn adapter()->Adapter{Adapter{inner:Box::new(Mem(Mutex::new(vec![1;8192]))),cache:std::sync::RwLock::new(BTreeMap::new()),budget:Factory::new(1024).budget}}
 #[test]fn invalidation(){let a=adapter();let mut b=[0;512];a.pread_exact(0,0,&mut b).unwrap();assert_eq!(b,[1;512]);a.pwrite_all(0,256,&[2;512]).unwrap();a.pread_exact(0,0,&mut b).unwrap();assert_eq!(&b[..256],&[1;256]);assert_eq!(&b[256..],&[2;256]);}
 #[test]fn bounded_seek(){let a=adapter();let mut b=[0;512];for i in 0..16{a.pread_exact(0,i*512,&mut b).unwrap();assert_eq!(b,[1;512]);assert!(a.budget.used.load(Ordering::Acquire)<=1024);}a.pread_exact(0,0,&mut b).unwrap();assert_eq!(b,[1;512]);}
 #[test]fn lifecycle(){let a=adapter();let mut b=[0;512];a.pread_exact(0,0,&mut b).unwrap();let next=a.take().unwrap();assert_eq!(a.budget.used.load(Ordering::Acquire),0);next.pread_exact(0,0,&mut b).unwrap();assert_eq!(b,[1;512]);}
 #[test]fn failed_read(){let a=adapter();let mut b=[0;512];assert!(a.pread_exact(0,8192,&mut b).is_err());assert_eq!(a.budget.used.load(Ordering::Acquire),0);}
}
