//! Packed integer storage and indexed rank/select over bit vectors.

#[derive(Default)]
pub(super) struct Bits {
    words: Vec<u64>,
    len: usize,
}

impl Bits {
    pub fn from_words(words: Vec<u64>, len: usize) -> Self {
        debug_assert_eq!(words.len(), len.div_ceil(64));
        Self { words, len }
    }

    pub fn words(&self) -> &[u64] {
        &self.words
    }

    pub fn len(&self) -> usize {
        self.len
    }

    pub fn push(&mut self, value: u64, width: usize) {
        if width == 0 {
            return;
        }
        let start = self.len;
        self.zeros(width);
        self.words[start / 64] |= value << (start % 64);
        if start % 64 + width > 64 {
            self.words[start / 64 + 1] |= value >> (64 - start % 64);
        }
    }

    pub fn zeros(&mut self, count: usize) {
        self.len += count;
        self.words.resize(self.len.div_ceil(64), 0);
    }

    pub fn get(&self, start: usize, width: usize) -> u64 {
        if width == 0 {
            return 0;
        }
        let mut value = self.words[start / 64] >> (start % 64);
        if start % 64 + width > 64 {
            value |= self.words[start / 64 + 1] << (64 - start % 64);
        }
        value & (u64::MAX >> (64 - width))
    }

    pub fn bit(&self, index: usize) -> bool {
        self.get(index, 1) != 0
    }

    pub fn next_one(&self, start: usize) -> Option<usize> {
        let word = *self.words.get(start / 64)? & (u64::MAX << (start % 64));
        if word != 0 {
            return Some(start / 64 * 64 + word.trailing_zeros() as usize);
        }
        self.words[start / 64 + 1..]
            .iter()
            .position(|&word| word != 0)
            .map(|i| {
                let index = start / 64 + 1 + i;
                index * 64 + self.words[index].trailing_zeros() as usize
            })
    }

    pub fn memory_bytes(&self) -> usize {
        self.words.capacity() * 8
    }

    pub fn shrink(&mut self) {
        self.words.shrink_to_fit();
    }
}

#[derive(Default)]
pub(super) struct Ranked {
    bits: Bits,
    rank: Vec<usize>,
    select: Vec<usize>,
}

impl Ranked {
    const RANK_WORDS: usize = 8;
    const SELECT_ONES: usize = 64;

    pub fn build(mut bits: Bits, select: bool) -> Self {
        let mut rank = Vec::with_capacity(bits.words.len().div_ceil(Self::RANK_WORDS) + 1);
        let mut samples = Vec::new();
        let mut count = 0;
        for (i, &word) in bits.words.iter().enumerate() {
            if i % Self::RANK_WORDS == 0 {
                rank.push(count);
            }
            let next = count + word.count_ones() as usize;
            if select && samples.len() * Self::SELECT_ONES < next {
                samples
                    .push(i * 64 + Self::in_word(word, samples.len() * Self::SELECT_ONES - count));
            }
            count = next;
        }
        rank.push(count);
        samples.shrink_to_fit();
        bits.shrink();
        Self {
            bits,
            rank,
            select: samples,
        }
    }

    fn in_word(mut word: u64, ordinal: usize) -> usize {
        for _ in 0..ordinal {
            word &= word - 1;
        }
        word.trailing_zeros() as usize
    }

    pub fn rank1(&self, end: usize) -> usize {
        let word = end / 64;
        let group = word / Self::RANK_WORDS;
        let mut count = self.rank[group];
        for &bits in &self.bits.words[group * Self::RANK_WORDS..word] {
            count += bits.count_ones() as usize;
        }
        if !end.is_multiple_of(64) {
            count += self.bits.get(word * 64, end % 64).count_ones() as usize;
        }
        count
    }

    pub fn select1(&self, ordinal: usize) -> usize {
        let sample = self.select[ordinal / Self::SELECT_ONES];
        let mut remaining = ordinal % Self::SELECT_ONES;
        let mut word = sample / 64;
        let mut bits = self.bits.words[word] & (u64::MAX << (sample % 64));
        loop {
            let count = bits.count_ones() as usize;
            if remaining < count {
                return word * 64 + Self::in_word(bits, remaining);
            }
            remaining -= count;
            word += 1;
            bits = self.bits.words[word];
        }
    }

    pub fn bit(&self, index: usize) -> bool {
        self.bits.bit(index)
    }

    pub fn len(&self) -> usize {
        self.bits.len()
    }

    pub fn memory_bytes(&self) -> usize {
        self.bits.memory_bytes()
            + (self.rank.capacity() + self.select.capacity()) * size_of::<usize>()
    }
}
