//! A continuous byte buffer that you can read and write to
//!
//! It's a lot like `bytes::BytesMut` but I couldn't figure out how to use that.

use std::io::{Read, Write};

/// MUST be big enough for all the HTTP headers and stuff
const CAPACITY: usize = 1_024;

pub(crate) struct Buffer {
    inner: Vec<u8>,
    offset: usize,
}

impl Default for Buffer {
    fn default() -> Self {
        Self {
            inner: Vec::with_capacity(CAPACITY),
            offset: 0,
        }
    }
}

impl Buffer {
    pub(crate) fn advance(&mut self, x: usize) -> usize {
        let bytes_to_advance = std::cmp::min(x, self.len());
        self.offset += x;
        if self.is_empty() {
            // Buffer is drained, allow writes again
            self.offset = 0;
            self.inner.clear();
        }
        bytes_to_advance
    }

    pub(crate) fn as_slice(&self) -> &[u8] {
        &self.inner[self.offset..]
    }

    pub(crate) fn is_empty(&self) -> bool {
        self.len() == 0
    }

    pub(crate) fn len(&self) -> usize {
        self.inner.len() - self.offset
    }

    #[must_use]
    pub(crate) fn read(&mut self, buf: &mut [u8]) -> usize {
        let bytes_to_copy = std::cmp::min(buf.len(), self.inner.len() - self.offset);
        let bytes_copied = (&self.as_slice()[0..bytes_to_copy])
            .read(buf)
            .expect("memcpy should never fail");
        assert_eq!(bytes_to_copy, bytes_copied);
        assert_eq!(self.advance(bytes_to_copy), bytes_to_copy);

        bytes_to_copy
    }

    #[must_use]
    pub(crate) fn write(&mut self, buf: &[u8]) -> usize {
        if self.offset != 0 {
            // Refuse writes if we're draining the buffer. This makes the implementation a lot simpler.
            return 0;
        }
        assert_eq!(self.offset, 0);
        let bytes_to_copy = std::cmp::min(buf.len(), self.inner.capacity() - self.inner.len());
        let bytes_copied = self
            .inner
            .write(&buf[0..bytes_to_copy])
            .expect("Vec should never error on a write");
        assert_eq!(self.inner.capacity(), CAPACITY);
        assert_eq!(bytes_to_copy, bytes_copied);
        bytes_copied
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn buffer() {
        let mut b = Buffer::default();

        let mut r = [0u8; 10];
        assert_eq!(b.read(&mut r), 0);

        let w = b"waaaooow";
        assert_eq!(b.write(w), 8);

        let mut r = [0u8; 10];
        assert_eq!(b.read(&mut r), 8);

        let w = b"waaaooow";
        assert_eq!(b.write(w), 8);

        assert_eq!(b.offset, 0);
        assert_eq!(b.inner.capacity(), 1_024);
        assert_eq!(b.inner.len(), 8);

        let w = [42u8; 1_024];
        assert_eq!(b.write(&w), 1_024 - 8);

        let w = b":3";
        assert_eq!(b.write(w), 0);

        let mut r = [0u8; 300];
        assert_eq!(b.read(&mut r), 300);
        assert_eq!(b.read(&mut r), 300);
        assert_eq!(b.read(&mut r), 300);

        assert_eq!(b.write(w), 0);

        assert_eq!(b.read(&mut r), 124);

        // After we read every single byte out, we can finally write again.
        assert_eq!(b.write(w), 2);
    }
}
