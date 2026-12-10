// Oracle for the C++ Q16.16 port: prints one line per operation so a C++ program can be diffed against it.
// Inputs come from a fixed-seed LCG shared with the C++ side (see tests/fixed_point_oracle.txt).
use fixed::types::extra::U16;
use fixed::FixedU32;

type F = FixedU32<U16>;

struct Lcg(u64);
impl Lcg {
    fn next(&mut self) -> u64 {
        self.0 = self.0.wrapping_mul(6364136223846793005).wrapping_add(1442695040888963407);
        self.0 >> 11
    }
    // A value in [0, 2^bits)
    fn bits(&mut self, bits: u32) -> u32 {
        // 64-bit mask: a 32-bit shift by 32 wraps silently in release builds (mask 0), not what is meant.
        (self.next() as u32) & (((1u64 << bits) - 1) as u32)
    }
}

fn main() {
    let mut rng = Lcg(42);
    let n: usize = std::env::args().nth(1).map(|s| s.parse().unwrap()).unwrap_or(4000);
    for _ in 0..n {
        // float -> fixed (from_num) for values in the CPU/GPU range
        let f = (rng.bits(20) as f32) / 1024.0 - 300.0 + (rng.bits(3) as f32) * 0.00390625;
        let a = F::from_num(f);
        println!("from_f32 {} bits {}", f.to_bits(), a.to_bits());
        // to_num f32 round trip
        let bits = rng.bits(32);
        let b = F::from_bits(bits);
        println!("to_f32 {} {}", bits, b.to_num::<f32>().to_bits());
        // integer -> fixed
        let k = rng.bits(12) as usize;
        println!("from_usize {} {}", k, F::from_num(k).to_bits());
        // arithmetic on random bit patterns (small values keep overflow out of the picture)
        let x = F::from_bits(rng.bits(24));
        let y = F::from_bits(rng.bits(24) | 1);
        println!("mul {} {} {}", x.to_bits(), y.to_bits(), (x * y).to_bits());
        println!("div {} {} {}", x.to_bits(), y.to_bits(), (x / y).to_bits());
        println!("add {} {} {}", x.to_bits(), y.to_bits(), (x + y).to_bits());
        println!("sub {} {} {}", x.to_bits(), y.to_bits(), (x - y).to_bits());
        println!("cmp {} {} {} {} {}", x.to_bits(), y.to_bits(), (x > y) as u8, (x <= y) as u8, (x == y) as u8);
        println!("satsub {} {} {}", x.to_bits(), y.to_bits(), x.to_bits().saturating_sub(y.to_bits()));
    }
}
