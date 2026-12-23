// Copyright 2025 OPPO.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

use crate::raw::fuse_abi::FuseAbiPod;
use crate::FuseResult;
use curvine_core_error::err_box;
use curvine_sys::FFIUtils;
use std::ffi::OsStr;
use std::mem::size_of;

// Decoder for FUSE request buffers.
pub(crate) struct FuseDecoder<'a> {
    buf: &'a [u8],
}

impl<'a> FuseDecoder<'a> {
    pub(crate) fn new(buf: &'a [u8]) -> Self {
        FuseDecoder { buf }
    }

    pub(crate) fn len(&self) -> usize {
        self.buf.len()
    }

    pub(crate) fn get_struct<T: FuseAbiPod>(&mut self) -> FuseResult<T> {
        let bytes = self.get_slice(size_of::<T>())?;
        Self::parse(bytes)
    }

    /// Copy `bytes` into an owned `T`.
    ///
    /// Length and zero-size preconditions are checked here. The read is
    /// unaligned, so `bytes` may start at any address; no reference to `T` is
    /// ever formed over the byte buffer. The `FuseAbiPod` bound guarantees
    /// every bit pattern is a valid `T`.
    pub(crate) fn parse<T: FuseAbiPod>(bytes: &[u8]) -> FuseResult<T> {
        let size = size_of::<T>();
        if size == 0 {
            return err_box!("Zero-sized FUSE ABI type is invalid");
        }
        if bytes.len() != size {
            return err_box!("Byte array length and type size mismatch");
        }

        // SAFETY: `bytes` is valid for reads of `size_of::<T>()` bytes,
        // `read_unaligned` has no alignment requirement, and `T: FuseAbiPod`
        // guarantees every bit pattern is a valid `T`.
        Ok(unsafe { std::ptr::read_unaligned(bytes.as_ptr().cast::<T>()) })
    }

    pub(crate) fn get_slice(&mut self, len: usize) -> FuseResult<&'a [u8]> {
        if len > self.buf.len() {
            return err_box!("Not found data");
        }
        let bytes = &self.buf[..len];
        self.buf = &self.buf[len..];
        Ok(bytes)
    }

    pub(crate) fn get_struct_vec<T: FuseAbiPod>(&mut self, count: usize) -> FuseResult<Vec<T>> {
        if count == 0 {
            return Ok(vec![]);
        }

        let item_size = size_of::<T>();
        if item_size == 0 {
            return err_box!("Zero-sized FUSE ABI type is invalid");
        }

        let max_count = self.buf.len() / item_size;
        if count > max_count {
            return err_box!(
                "Not enough data for {} structures: requested {}, available {}",
                std::any::type_name::<T>(),
                count,
                max_count
            );
        }

        let mut res = Vec::with_capacity(count);
        for _ in 0..count {
            res.push(self.get_struct()?);
        }
        Ok(res)
    }

    pub(crate) fn get_os_str(&mut self) -> FuseResult<&'a OsStr> {
        let len = match self.buf.iter().position(|&c| c == 0) {
            None => return err_box!("Not found data"),
            Some(v) => v,
        };

        let bytes = self.get_slice(len)?;
        let _zero = self.get_slice(1)?;
        Ok(FFIUtils::get_os_str(bytes))
    }

    /// Fetch a slice of all remaining bytes.
    pub(crate) fn get_all(&mut self) -> FuseResult<&'a [u8]> {
        let bytes = self.buf;
        self.buf = &[];
        Ok(bytes)
    }

    /// Get exactly the specified number of bytes (for FUSE_SETXATTR value)
    pub(crate) fn get_bytes(&mut self, size: usize) -> FuseResult<&'a [u8]> {
        if size > self.buf.len() {
            return err_box!("Not enough data for specified size");
        }
        self.get_slice(size)
    }

    pub(crate) fn ensure_empty(&self) -> FuseResult<()> {
        if self.buf.is_empty() {
            Ok(())
        } else {
            err_box!("Unexpected trailing request data: {} bytes", self.buf.len())
        }
    }
}

#[cfg(test)]
pub mod tests {
    use crate::raw::fuse_abi::{
        fuse_file_lock, fuse_forget_one, fuse_in_header, fuse_lk_in, fuse_setattr_in,
    };
    use crate::session::fuse_decoder::FuseDecoder;
    use crate::FuseUtils;
    use curvine_core_error::CommonResult;
    use std::mem::{align_of, size_of};

    const DATA: [u8; 10] = [0x66, 0x6f, 0x6f, 0x00, 0x62, 0x61, 0x72, 0x00, 0x62, 0x61];

    #[test]
    fn string() -> CommonResult<()> {
        let mut coder = FuseDecoder::new(&DATA);

        let str1 = coder.get_os_str()?;
        assert_eq!(str1, "foo");

        let str2 = coder.get_os_str().unwrap();
        assert_eq!(str2, "bar");

        assert_eq!(coder.len(), 2);

        Ok(())
    }

    #[test]
    fn ensure_empty_rejects_remaining_bytes() {
        let mut decoder = FuseDecoder::new(&DATA);
        decoder.get_slice(DATA.len() - 1).unwrap();

        let err = decoder.ensure_empty().unwrap_err();
        assert!(err.to_string().contains("1 bytes"));
    }

    /// Copy `value`'s bytes into a buffer at `offset` past an 8-aligned base,
    /// so the returned slice starts at a deliberately misaligned address.
    fn place_at<T>(backing: &mut Vec<u64>, value: &T, offset: usize) -> (usize, usize) {
        let size = size_of::<T>();
        backing.clear();
        backing.resize((offset + size).div_ceil(8) + 1, 0);
        let bytes = FuseUtils::struct_as_bytes(value);
        // SAFETY: `backing` has at least `offset + size` bytes of u64 storage.
        let raw = unsafe {
            std::slice::from_raw_parts_mut(backing.as_mut_ptr().cast::<u8>(), backing.len() * 8)
        };
        raw[offset..offset + size].copy_from_slice(bytes);
        (offset, size)
    }

    fn backing_bytes(backing: &[u64]) -> &[u8] {
        // SAFETY: any u64 storage is valid to view as initialized bytes.
        unsafe { std::slice::from_raw_parts(backing.as_ptr().cast::<u8>(), backing.len() * 8) }
    }

    #[test]
    fn decodes_abi_structs_at_unaligned_offsets() {
        let header = fuse_in_header {
            len: 0x1122_3344,
            opcode: 26,
            unique: 0x0102_0304_0506_0708,
            nodeid: 0x1112_1314_1516_1718,
            uid: 1000,
            gid: 1001,
            pid: 4242,
            padding: 0,
        };
        let setattr = fuse_setattr_in {
            valid: 0x7f,
            fh: 0xdead_beef_cafe_f00d,
            size: u64::MAX - 1,
            mtime: 1_700_000_000,
            uid: 7,
            gid: 8,
            ..Default::default()
        };
        let lk = fuse_lk_in {
            fh: 3,
            owner: 0xabcd_ef01_2345_6789,
            lk: fuse_file_lock {
                start: 10,
                end: u64::MAX,
                typ: libc::F_WRLCK as u32,
                pid: 99,
            },
            lk_flags: 1,
            padding: 0,
        };

        let mut backing = Vec::new();
        for offset in [1usize, 2, 4] {
            let (o, n) = place_at(&mut backing, &header, offset);
            let bytes = &backing_bytes(&backing)[o..o + n];
            assert_ne!(bytes.as_ptr() as usize % align_of::<fuse_in_header>(), 0);
            let got: fuse_in_header = FuseDecoder::parse(bytes).unwrap();
            assert_eq!(got.len, header.len);
            assert_eq!(got.opcode, header.opcode);
            assert_eq!(got.unique, header.unique);
            assert_eq!(got.nodeid, header.nodeid);
            assert_eq!((got.uid, got.gid, got.pid), (1000, 1001, 4242));

            let (o, n) = place_at(&mut backing, &setattr, offset);
            let mut decoder = FuseDecoder::new(&backing_bytes(&backing)[o..o + n]);
            let got: fuse_setattr_in = decoder.get_struct().unwrap();
            assert_eq!(got.valid, setattr.valid);
            assert_eq!(got.fh, setattr.fh);
            assert_eq!(got.size, setattr.size);
            assert_eq!(got.mtime, setattr.mtime);
            assert_eq!((got.uid, got.gid), (7, 8));
            decoder.ensure_empty().unwrap();

            let (o, n) = place_at(&mut backing, &lk, offset);
            let mut decoder = FuseDecoder::new(&backing_bytes(&backing)[o..o + n]);
            let got: fuse_lk_in = decoder.get_struct().unwrap();
            assert_eq!(got.fh, 3);
            assert_eq!(got.owner, lk.owner);
            assert_eq!(got.lk.start, 10);
            assert_eq!(got.lk.end, u64::MAX);
            assert_eq!(got.lk.typ, libc::F_WRLCK as u32);
            assert_eq!(got.lk.pid, 99);
            assert_eq!(got.lk_flags, 1);
        }
    }

    #[test]
    fn decodes_struct_vec_at_unaligned_offsets() {
        let nodes = [
            fuse_forget_one {
                nodeid: 0x0102_0304_0506_0708,
                nlookup: 1,
            },
            fuse_forget_one {
                nodeid: 0x1112_1314_1516_1718,
                nlookup: u64::MAX,
            },
            fuse_forget_one {
                nodeid: 3,
                nlookup: 0x8000_0000_0000_0000,
            },
        ];

        let mut backing = Vec::new();
        for offset in [1usize, 2, 4] {
            let (o, n) = place_at(&mut backing, &nodes, offset);
            let mut decoder = FuseDecoder::new(&backing_bytes(&backing)[o..o + n]);
            let got = decoder
                .get_struct_vec::<fuse_forget_one>(nodes.len())
                .unwrap();
            assert_eq!(got.len(), nodes.len());
            for (got, want) in got.iter().zip(nodes.iter()) {
                assert_eq!(got.nodeid, want.nodeid);
                assert_eq!(got.nlookup, want.nlookup);
            }
            decoder.ensure_empty().unwrap();
        }
    }

    #[test]
    fn parse_rejects_length_mismatch() {
        let bytes = [0u8; size_of::<fuse_in_header>() + 1];
        let err = FuseDecoder::parse::<fuse_in_header>(&bytes).unwrap_err();
        assert!(err.to_string().contains("length and type size mismatch"));
        let err = FuseDecoder::parse::<fuse_in_header>(&bytes[..4]).unwrap_err();
        assert!(err.to_string().contains("length and type size mismatch"));
    }

    #[repr(C)]
    #[derive(Clone, Copy, Debug)]
    struct TestZst;

    // SAFETY: test-only marker type; a ZST carries no bit patterns.
    unsafe impl crate::raw::fuse_abi::FuseAbiPod for TestZst {}

    #[test]
    fn rejects_zero_sized_abi_type() {
        let err = FuseDecoder::parse::<TestZst>(&[]).unwrap_err();
        assert!(err.to_string().contains("Zero-sized"));

        let mut decoder = FuseDecoder::new(&[]);
        let err = decoder.get_struct_vec::<TestZst>(1).unwrap_err();
        assert!(err.to_string().contains("Zero-sized"));

        let mut decoder = FuseDecoder::new(&[]);
        assert!(decoder
            .get_struct_vec::<TestZst>(0)
            .expect("zero count is a no-op")
            .is_empty());
    }

    #[test]
    fn get_struct_vec_rejects_short_input() {
        let mut decoder = FuseDecoder::new(&[]);
        let err = decoder.get_struct_vec::<fuse_in_header>(1).unwrap_err();
        assert!(err.to_string().contains("Not enough data"));
    }
}
