use shared_memory::ShmemConf;
use std::ptr;
use std::sync::atomic::{AtomicU32, Ordering};

pub const SHM_SIZE: usize = 4096;
pub const SHM_FLINK: &str = "../../device_data.shm";

#[repr(C)]
pub struct SHMHeader {
    pub version: AtomicU32,
    pub data_len: AtomicU32,
}

fn shm_read(shm: &shared_memory::Shmem) -> Option<Vec<u8>> {
    let base = shm.as_ptr();

    unsafe {
        let header = &*(base as *const SHMHeader);
        let data_ptr = base.add(std::mem::size_of::<SHMHeader>());

        // Sequence lock
        // Used to avoid having bad data
        // ver1 and ver2 are defined in the header by the writter
        loop {
            let ver1 = header.version.load(Ordering::Acquire);
            if ver1 % 2 != 0 {
                std::hint::spin_loop();
                continue;
            }

            let len = header.data_len.load(Ordering::Relaxed) as usize;
            if len == 0 || len > SHM_SIZE - std::mem::size_of::<SHMHeader>() {
                return None;
            }

            let mut buf = vec![0u8; len];
            ptr::copy_nonoverlapping(data_ptr, buf.as_mut_ptr(), len);

            let ver2 = header.version.load(Ordering::Acquire);
            if ver1 == ver2 {
                return Some(buf);
            }
        }
    }
}

fn main() {
    let shm = ShmemConf::new()
        .flink(SHM_FLINK)
        .open()
        .expect("SHM not found");

    loop {
        if let Some(data) = shm_read(&shm) {
            let text = std::str::from_utf8(&data).unwrap_or("<binary>");
            println!("Read: {}", text);
        }
        std::thread::sleep(std::time::Duration::from_millis(1));
    }
}
