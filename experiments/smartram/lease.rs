include!(pool.rs);
struct PieceLease(Arc<[u8]>);
impl PieceLease { fn acquire(p:&Pool,id:u64)->Option<Self>{p.read(id).map(Self)} fn bytes(&self)->&[u8]{&self.0} }
#[test] fn lease_lifecycle(){let mut p=Pool::new(8);assert!(p.insert(1,&[42;8]));let a=PieceLease::acquire(&p,1).unwrap();let b=PieceLease::acquire(&p,1).unwrap();assert!(!p.retire(1));drop(a);assert!(!p.retire(1));assert_eq!(b.bytes(),&[42;8]);drop(b);assert!(p.retire(1));assert!(PieceLease::acquire(&p,1).is_none());}
