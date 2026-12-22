use std::{collections::BTreeMap,sync::Arc};
struct Pool { cap:usize, used:usize, blocks:BTreeMap<u64,Arc<[u8]>> }
impl Pool {
 fn new(cap:usize)->Self{Self{cap,used:0,blocks:BTreeMap::new()}}
 fn insert(&mut self,id:u64,data:&[u8])->bool { if self.blocks.contains_key(&id){return false} if data.len()>self.cap-self.used{return false} self.blocks.insert(id,Arc::from(data));self.used+=data.len();true }
 fn read(&self,id:u64)->Option<Arc<[u8]>>{self.blocks.get(&id).cloned()}
 fn retire(&mut self,id:u64)->bool{if !self.blocks.get(&id).is_some_and(|b|Arc::strong_count(b)==1){return false} let b=self.blocks.remove(&id).unwrap();self.used-=b.len();true}
}
#[test] fn rolling(){let mut p=Pool::new(4096);for i in 0..10000{if i>=4{assert!(p.retire(i-4));}assert!(p.insert(i,&[7;1024]));assert!(p.used<=4096);assert_eq!(p.read(i).unwrap()[0],7);}}
#[test] fn pinned(){let mut p=Pool::new(1024);assert!(p.insert(1,&[3;1024]));let r=p.read(1).unwrap();assert!(!p.retire(1));assert!(!p.insert(2,&[4;1]));drop(r);assert!(p.retire(1));assert!(p.insert(2,&[4;1024]));}
#[test] fn seek(){let mut p=Pool::new(4);assert!(p.insert(0,&[1;4]));assert!(p.retire(0));assert!(p.read(0).is_none());assert!(p.insert(0,&[1;4]));assert_eq!(&*p.read(0).unwrap(),&[1;4]);}
#[test] fn invalid(){let mut p=Pool::new(4);assert!(!p.insert(0,&[0;5]));assert!(!p.retire(0));assert!(p.insert(0,&[1;4]));assert!(!p.insert(0,&[2;4]));assert_eq!(p.used,4);}
struct PieceLease(Arc<[u8]>);
impl PieceLease { fn acquire(p:&Pool,id:u64)->Option<Self>{p.read(id).map(Self)} fn bytes(&self)->&[u8]{&self.0} }
#[test] fn lease_lifecycle(){let mut p=Pool::new(8);assert!(p.insert(1,&[42;8]));let a=PieceLease::acquire(&p,1).unwrap();let b=PieceLease::acquire(&p,1).unwrap();assert!(!p.retire(1));drop(a);assert!(!p.retire(1));assert_eq!(b.bytes(),&[42;8]);drop(b);assert!(p.retire(1));assert!(PieceLease::acquire(&p,1).is_none());}
