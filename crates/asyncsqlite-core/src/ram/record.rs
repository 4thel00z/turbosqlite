//! The page log's format. The log opens with a header naming the database
//! file it applies to: that file's length and a CRC-32 of its first 100
//! bytes, whose change counter and format bytes move with every outside
//! write. Then come records, one per committed transaction: the file size
//! after the commit and the bytes of every range it wrote. A checkpoint
//! appends a marker before it writes the database file.
//!
//! Header, little-endian: magic u32, length u64, header CRC u32, CRC-32 of
//! the preceding 16 bytes. Record: magic u32, body length u64, body, CRC-32
//! of the body. The body is seq u64, size u64, range count u32, then per
//! range offset u64, length u32 and the bytes.

const MAGIC: u32 = 0x4c52_5341;
const HEADER_MAGIC: u32 = 0x484c_5341;
const MARKER: u32 = 0x4b43_5341;
const MARKER_LENGTH: usize = 8;
pub const HEADER_LENGTH: usize = 4 + 8 + 4 + 4;
pub const DATABASE_HEADER: usize = 100;
const HEAD: usize = 4 + 8;
const TAIL: usize = 4;
const BODY_HEAD: usize = 8 + 8 + 4;
const RANGE_HEAD: usize = 8 + 4;

/// What the log header records about the database file it applies to.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Identity {
    length: u64,
    header_crc: u32,
}

impl Identity {
    /// The identity of a file `length` bytes long that starts with `start`.
    pub fn of(length: u64, start: &[u8]) -> Self {
        let header = start.get(..DATABASE_HEADER).unwrap_or(start);
        Self {
            length,
            header_crc: crc32fast::hash(header),
        }
    }

    pub fn encode(self) -> Vec<u8> {
        let mut out = Vec::with_capacity(HEADER_LENGTH);
        out.extend_from_slice(&HEADER_MAGIC.to_le_bytes());
        out.extend_from_slice(&self.length.to_le_bytes());
        out.extend_from_slice(&self.header_crc.to_le_bytes());
        out.extend_from_slice(&crc32fast::hash(&out).to_le_bytes());
        out
    }

    /// The header at the start of `bytes`, or None when it is missing or torn.
    pub fn decode(bytes: &[u8]) -> Option<Self> {
        let mut reader = Reader { bytes, at: 0 };
        if reader.u32()? != HEADER_MAGIC {
            return None;
        }
        let length = reader.u64()?;
        let header_crc = reader.u32()?;
        let covered = bytes.get(..reader.at)?;
        if crc32fast::hash(covered) != reader.u32()? {
            return None;
        }
        Some(Self { length, header_crc })
    }
}

pub struct Record<'a> {
    pub seq: u64,
    pub size: u64,
    pub ranges: Vec<(u64, &'a [u8])>,
}

/// Encodes a record; its checksum is filled in later by [`seal`].
pub fn encode(seq: u64, size: u64, ranges: &[(u64, &[u8])]) -> Vec<u8> {
    let body = BODY_HEAD
        + ranges
            .iter()
            .map(|(_, bytes)| RANGE_HEAD + bytes.len())
            .sum::<usize>();
    let mut out = Vec::with_capacity(HEAD + body + TAIL);
    out.extend_from_slice(&MAGIC.to_le_bytes());
    out.extend_from_slice(&(body as u64).to_le_bytes());
    out.extend_from_slice(&seq.to_le_bytes());
    out.extend_from_slice(&size.to_le_bytes());
    out.extend_from_slice(&(ranges.len() as u32).to_le_bytes());
    for (offset, bytes) in ranges {
        out.extend_from_slice(&offset.to_le_bytes());
        out.extend_from_slice(&(bytes.len() as u32).to_le_bytes());
        out.extend_from_slice(bytes);
    }
    out.extend_from_slice(&[0; TAIL]);
    out
}

/// Writes the body checksum into the record's last four bytes.
pub fn seal(record: &mut [u8]) {
    let Some(end) = record.len().checked_sub(TAIL) else {
        return;
    };
    let crc = record
        .get(HEAD..end)
        .map_or(0, crc32fast::hash)
        .to_le_bytes();
    if let Some(tail) = record.get_mut(end..) {
        tail.copy_from_slice(&crc);
    }
}

struct Reader<'a> {
    bytes: &'a [u8],
    at: usize,
}

impl<'a> Reader<'a> {
    fn take(&mut self, n: usize) -> Option<&'a [u8]> {
        let slice = self.bytes.get(self.at..self.at.checked_add(n)?)?;
        self.at += n;
        Some(slice)
    }

    fn u32(&mut self) -> Option<u32> {
        Some(u32::from_le_bytes(self.take(4)?.try_into().ok()?))
    }

    fn u64(&mut self) -> Option<u64> {
        Some(u64::from_le_bytes(self.take(8)?.try_into().ok()?))
    }
}

/// The record at the start of `bytes` and its encoded length, or None when
/// the bytes are not a whole, intact record.
pub fn decode(bytes: &[u8]) -> Option<(Record<'_>, usize)> {
    let mut head = Reader { bytes, at: 0 };
    if head.u32()? != MAGIC {
        return None;
    }
    let body_length = usize::try_from(head.u64()?).ok()?;
    let body = head.take(body_length)?;
    let crc = head.u32()?;
    if crc32fast::hash(body) != crc {
        return None;
    }
    let mut reader = Reader { bytes: body, at: 0 };
    let seq = reader.u64()?;
    let size = reader.u64()?;
    let count = reader.u32()?;
    let ranges = (0..count)
        .map(|_| {
            let offset = reader.u64()?;
            let length = usize::try_from(reader.u32()?).ok()?;
            Some((offset, reader.take(length)?))
        })
        .collect::<Option<Vec<_>>>()?;
    Some((Record { seq, size, ranges }, head.at))
}

/// Appended and synced before a checkpoint starts writing the database file,
/// so recovery knows those writes were its own.
pub fn checkpoint_marker() -> [u8; MARKER_LENGTH] {
    let mut marker = [0; MARKER_LENGTH];
    marker[..4].copy_from_slice(&MARKER.to_le_bytes());
    marker[4..].copy_from_slice(&(!MARKER).to_le_bytes());
    marker
}

/// The records after a log header.
pub struct Decoded<'a> {
    pub records: Vec<Record<'a>>,
    /// The bytes the records cover.
    pub length: usize,
    /// Whether the records end in a checkpoint marker: a checkpoint was
    /// writing the database file when the log stopped.
    pub checkpointing: bool,
}

/// Every intact record from the start of `bytes`, in order, stopping at the
/// first torn or out-of-sequence one or at a checkpoint marker.
pub fn decode_all(bytes: &[u8]) -> Decoded<'_> {
    let mut records: Vec<Record<'_>> = Vec::new();
    let mut at = 0;
    while let Some((record, length)) = bytes.get(at..).and_then(decode) {
        let in_sequence = records
            .last()
            .is_none_or(|last| last.seq.checked_add(1) == Some(record.seq));
        if !in_sequence {
            break;
        }
        records.push(record);
        at += length;
    }
    let checkpointing = bytes
        .get(at..)
        .and_then(|rest| rest.get(..MARKER_LENGTH))
        .is_some_and(|marker| marker == checkpoint_marker());
    Decoded {
        records,
        length: at,
        checkpointing,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn round_trip_and_torn_tail() {
        let mut first = encode(1, 8192, &[(0, &[1u8; 4096][..]), (4096, &[2u8; 16][..])]);
        seal(&mut first);
        let mut second = encode(2, 4096, &[]);
        seal(&mut second);
        let mut log = [first.clone(), second.clone()].concat();
        let decoded = decode_all(&log);
        assert_eq!(decoded.records.len(), 2);
        assert!(!decoded.checkpointing);
        assert_eq!(decoded.records[0].ranges[1], (4096, &[2u8; 16][..]));
        assert_eq!(decoded.records[1].size, 4096);
        log.truncate(log.len() - 1);
        assert_eq!(decode_all(&log).records.len(), 1);
        let marked = [first.clone(), checkpoint_marker().to_vec()].concat();
        let decoded = decode_all(&marked);
        assert_eq!(decoded.records.len(), 1);
        assert!(decoded.checkpointing);
        assert!(!decode_all(&marked[..marked.len() - 1]).checkpointing);
        let mut flipped = first;
        flipped[40] ^= 1;
        assert!(decode(&flipped).is_none());
    }

    #[test]
    fn header_names_the_database() {
        let identity = Identity::of(8192, &[7u8; 4096]);
        let encoded = identity.encode();
        assert_eq!(encoded.len(), HEADER_LENGTH);
        assert_eq!(Identity::decode(&encoded), Some(identity));
        assert_ne!(Identity::of(8192, &[8u8; 4096]), identity);
        assert_eq!(Identity::decode(&encoded[..HEADER_LENGTH - 1]), None);
    }
}
