//! Minimal zero-dependency ISO/IEC 18004 QR Code encoder (Byte mode, ECC Level L,
//! Versions 1..=14, up to 458 bytes) with compact UTF-8 half-block terminal rendering.

/// Encodes `payload` into a scannable UTF-8 half-block QR string for terminal output.
/// Returns `None` if `payload` exceeds Version 14 Level-L capacity (458 bytes).
pub(crate) fn render_terminal_qr(payload: &str) -> Option<String> {
    let matrix = encode_qr_byte_l(payload.as_bytes())?;
    Some(render_half_blocks(&matrix, 2))
}

/// Version metadata for ECC Level L (Byte mode):
/// `(version, total_codewords, ec_codewords_per_block, group1_blocks, group1_data, group2_blocks, group2_data)`
const VERSION_L_SPECS: &[(usize, usize, usize, usize, usize, usize, usize)] = &[
    (1, 26, 7, 1, 19, 0, 0),
    (2, 44, 10, 1, 34, 0, 0),
    (3, 70, 15, 1, 55, 0, 0),
    (4, 100, 20, 1, 80, 0, 0),
    (5, 134, 26, 1, 108, 0, 0),
    (6, 172, 18, 2, 68, 0, 0),
    (7, 196, 20, 2, 78, 0, 0),
    (8, 242, 24, 2, 97, 0, 0),
    (9, 292, 30, 2, 116, 0, 0),
    (10, 346, 18, 2, 68, 2, 69),
    (11, 404, 20, 4, 81, 0, 0),
    (12, 466, 24, 2, 92, 2, 93),
    (13, 532, 26, 4, 107, 0, 0),
    (14, 581, 30, 3, 115, 1, 116),
];

/// Alignment pattern center coordinates per version (1..=14).
const ALIGNMENT_CENTERS: &[&[usize]] = &[
    &[],
    &[6, 18],
    &[6, 22],
    &[6, 26],
    &[6, 30],
    &[6, 34],
    &[6, 22, 38],
    &[6, 24, 42],
    &[6, 26, 46],
    &[6, 28, 50],
    &[6, 30, 54],
    &[6, 32, 58],
    &[6, 34, 62],
    &[6, 26, 46, 66],
];

/// Encodes arbitrary bytes into a square `size x size` QR boolean matrix (`true` = dark).
pub(crate) fn encode_qr_byte_l(data: &[u8]) -> Option<Vec<Vec<bool>>> {
    let spec = VERSION_L_SPECS
        .iter()
        .find(|&&(ver, _, _, g1b, g1d, g2b, g2d)| {
            let total_data_bytes = g1b * g1d + g2b * g2d;
            let char_count_bits = if ver <= 9 { 8 } else { 16 };
            let needed_bits = 4 + char_count_bits + data.len() * 8;
            needed_bits <= total_data_bytes * 8
        })?;

    let &(version, _total_cw, ec_per_block, g1_blocks, g1_data, g2_blocks, g2_data) = spec;
    let total_data_bytes = g1_blocks * g1_data + g2_blocks * g2_data;

    // 1. Build Byte-mode bit stream.
    let mut bits = Vec::with_capacity(total_data_bytes * 8);
    push_bits(&mut bits, 0b0100, 4); // Byte mode indicator
    let cc_bits = if version <= 9 { 8 } else { 16 };
    push_bits(&mut bits, data.len() as u32, cc_bits);
    for &b in data {
        push_bits(&mut bits, b as u32, 8);
    }
    let capacity_bits = total_data_bytes * 8;
    let terminator = (capacity_bits - bits.len()).min(4);
    push_bits(&mut bits, 0, terminator);
    while bits.len() % 8 != 0 {
        bits.push(false);
    }
    let mut data_codewords = Vec::with_capacity(total_data_bytes);
    for chunk in bits.as_chunks::<8>().0 {
        let mut byte = 0u8;
        for &bit in chunk {
            byte = (byte << 1) | u8::from(bit);
        }
        data_codewords.push(byte);
    }
    let pad_bytes = [0xec_u8, 0x11_u8];
    let mut pad_idx = 0;
    while data_codewords.len() < total_data_bytes {
        data_codewords.push(pad_bytes[pad_idx % 2]);
        pad_idx += 1;
    }

    // 2. Split into RS blocks & compute ECC codewords.
    let mut data_blocks: Vec<Vec<u8>> = Vec::with_capacity(g1_blocks + g2_blocks);
    let mut ec_blocks: Vec<Vec<u8>> = Vec::with_capacity(g1_blocks + g2_blocks);
    let mut cursor = 0usize;
    for _ in 0..g1_blocks {
        let block = data_codewords[cursor..cursor + g1_data].to_vec();
        cursor += g1_data;
        ec_blocks.push(rs_compute_remainder(&block, ec_per_block));
        data_blocks.push(block);
    }
    for _ in 0..g2_blocks {
        let block = data_codewords[cursor..cursor + g2_data].to_vec();
        cursor += g2_data;
        ec_blocks.push(rs_compute_remainder(&block, ec_per_block));
        data_blocks.push(block);
    }

    // 3. Interleave data and EC codewords.
    let max_data_len = g1_data.max(g2_data);
    let mut final_bytes = Vec::with_capacity(total_data_bytes + ec_blocks.len() * ec_per_block);
    for i in 0..max_data_len {
        for block in &data_blocks {
            if i < block.len() {
                final_bytes.push(block[i]);
            }
        }
    }
    for i in 0..ec_per_block {
        for block in &ec_blocks {
            final_bytes.push(block[i]);
        }
    }

    // 4. Construct function-pattern matrix and place codewords.
    let size = version * 4 + 17;
    let mut modules = vec![vec![false; size]; size];
    let mut is_function = vec![vec![false; size]; size];
    draw_function_patterns(version, &mut modules, &mut is_function);
    draw_codewords(&final_bytes, &mut modules, &is_function);

    // 5. Evaluate all 8 masks and pick the lowest penalty.
    let mut best_mask = 0u8;
    let mut best_penalty = u32::MAX;
    let mut best_modules = modules.clone();
    for mask in 0..8u8 {
        let mut candidate = modules.clone();
        apply_mask(mask, &mut candidate, &is_function);
        draw_format_bits(mask, &mut candidate);
        if version >= 7 {
            draw_version_bits(version, &mut candidate);
        }
        let penalty = penalty_score(&candidate);
        if penalty < best_penalty {
            best_penalty = penalty;
            best_mask = mask;
            best_modules = candidate;
        }
    }
    let _ = best_mask;
    Some(best_modules)
}

fn push_bits(out: &mut Vec<bool>, val: u32, len: usize) {
    for i in (0..len).rev() {
        out.push(((val >> i) & 1) != 0);
    }
}

fn gf_mul(mut x: u8, mut y: u8) -> u8 {
    let mut z = 0u8;
    for _ in 0..8 {
        if (y & 1) != 0 {
            z ^= x;
        }
        let carry = (x & 0x80) != 0;
        x <<= 1;
        if carry {
            x ^= 0x1d; // x^8 + x^4 + x^3 + x^2 + 1
        }
        y >>= 1;
    }
    z
}

fn rs_generator_poly(degree: usize) -> Vec<u8> {
    let mut poly = vec![0u8; degree];
    poly[degree - 1] = 1;
    let mut root = 1u8;
    for _ in 0..degree {
        for j in 0..degree {
            poly[j] = gf_mul(poly[j], root);
            if j + 1 < degree {
                poly[j] ^= poly[j + 1];
            }
        }
        root = gf_mul(root, 0x02);
    }
    poly
}

fn rs_compute_remainder(data: &[u8], degree: usize) -> Vec<u8> {
    let generator = rs_generator_poly(degree);
    let mut rem = vec![0u8; degree];
    for &b in data {
        let factor = b ^ rem[0];
        rem.rotate_left(1);
        rem[degree - 1] = 0;
        for j in 0..degree {
            rem[j] ^= gf_mul(generator[j], factor);
        }
    }
    rem
}

fn set_function(
    modules: &mut [Vec<bool>],
    is_fn: &mut [Vec<bool>],
    x: usize,
    y: usize,
    dark: bool,
) {
    modules[y][x] = dark;
    is_fn[y][x] = true;
}

fn draw_finder_pattern(modules: &mut [Vec<bool>], is_fn: &mut [Vec<bool>], cx: isize, cy: isize) {
    let size = modules.len() as isize;
    for dy in -4..=4 {
        for dx in -4..=4 {
            let x = cx + dx;
            let y = cy + dy;
            if x >= 0 && x < size && y >= 0 && y < size {
                let dist = dx.abs().max(dy.abs());
                let dark = dist != 2 && dist != 4;
                set_function(modules, is_fn, x as usize, y as usize, dark);
            }
        }
    }
}

fn draw_alignment_pattern(
    modules: &mut [Vec<bool>],
    is_fn: &mut [Vec<bool>],
    cx: usize,
    cy: usize,
) {
    for dy in -2isize..=2 {
        for dx in -2isize..=2 {
            let dist = dx.abs().max(dy.abs());
            let dark = dist != 1;
            set_function(
                modules,
                is_fn,
                (cx as isize + dx) as usize,
                (cy as isize + dy) as usize,
                dark,
            );
        }
    }
}

fn draw_function_patterns(version: usize, modules: &mut [Vec<bool>], is_fn: &mut [Vec<bool>]) {
    let size = modules.len();
    // Timing patterns
    for i in 0..size {
        set_function(modules, is_fn, 6, i, i % 2 == 0);
        set_function(modules, is_fn, i, 6, i % 2 == 0);
    }
    // Finder patterns (TL, TR, BL)
    draw_finder_pattern(modules, is_fn, 3, 3);
    draw_finder_pattern(modules, is_fn, size as isize - 4, 3);
    draw_finder_pattern(modules, is_fn, 3, size as isize - 4);

    // Alignment patterns
    let centers = ALIGNMENT_CENTERS[version - 1];
    for (i, &cy) in centers.iter().enumerate() {
        for (j, &cx) in centers.iter().enumerate() {
            let is_corner = (i == 0 && j == 0)
                || (i == 0 && j + 1 == centers.len())
                || (i + 1 == centers.len() && j == 0);
            if !is_corner {
                draw_alignment_pattern(modules, is_fn, cx, cy);
            }
        }
    }

    // Reserve format info cells (and dark module)
    for i in 0..=8 {
        if i != 6 {
            set_function(modules, is_fn, 8, i, false);
            set_function(modules, is_fn, i, 8, false);
        }
    }
    for i in 0..8 {
        set_function(modules, is_fn, size - 1 - i, 8, false);
    }
    for i in 0..7 {
        set_function(modules, is_fn, 8, size - 1 - i, false);
    }
    set_function(modules, is_fn, 8, size - 8, true); // Dark module

    // Reserve version info cells (versions >= 7)
    if version >= 7 {
        for i in 0..6 {
            for j in 0..3 {
                set_function(modules, is_fn, size - 11 + j, i, false);
                set_function(modules, is_fn, i, size - 11 + j, false);
            }
        }
    }
}

fn draw_codewords(data: &[u8], modules: &mut [Vec<bool>], is_fn: &[Vec<bool>]) {
    let size = modules.len();
    let mut bit_idx = 0usize;
    let total_bits = data.len() * 8;
    let mut right = size as isize - 1;
    while right >= 1 {
        if right == 6 {
            right = 5;
        }
        let upward = (((right + 1) / 2) & 1) == ((size as isize / 2) & 1);
        for vert in 0..size {
            let y = if upward { size - 1 - vert } else { vert };
            for j in 0..2 {
                let x = (right - j) as usize;
                if !is_fn[y][x] {
                    let dark = if bit_idx < total_bits {
                        ((data[bit_idx >> 3] >> (7 - (bit_idx & 7))) & 1) != 0
                    } else {
                        false
                    };
                    modules[y][x] = dark;
                    bit_idx += 1;
                }
            }
        }
        right -= 2;
    }
}

fn apply_mask(mask: u8, modules: &mut [Vec<bool>], is_fn: &[Vec<bool>]) {
    let size = modules.len();
    for y in 0..size {
        for x in 0..size {
            if is_fn[y][x] {
                continue;
            }
            let invert = match mask {
                0 => (x + y).is_multiple_of(2),
                1 => y.is_multiple_of(2),
                2 => x.is_multiple_of(3),
                3 => (x + y).is_multiple_of(3),
                4 => (y / 2 + x / 3).is_multiple_of(2),
                5 => (x * y) % 2 + (x * y) % 3 == 0,
                6 => ((x * y) % 2 + (x * y) % 3).is_multiple_of(2),
                7 => ((x + y) % 2 + (x * y) % 3).is_multiple_of(2),
                _ => false,
            };
            if invert {
                modules[y][x] = !modules[y][x];
            }
        }
    }
}

fn draw_format_bits(mask: u8, modules: &mut [Vec<bool>]) {
    // ECC Level L = 01
    let data = (0b01u32 << 3) | u32::from(mask);
    let mut rem = data;
    for _ in 0..10 {
        rem = (rem << 1) ^ (((rem >> 9) & 1) * 0x537);
    }
    let bits = ((data << 10) | rem) ^ 0x5412;
    let size = modules.len();

    // First copy (around top-left)
    for (i, row) in modules.iter_mut().enumerate().take(6) {
        row[8] = ((bits >> i) & 1) != 0;
    }
    modules[7][8] = ((bits >> 6) & 1) != 0;
    modules[8][8] = ((bits >> 7) & 1) != 0;
    modules[8][7] = ((bits >> 8) & 1) != 0;
    for i in 9..15 {
        modules[8][14 - i] = ((bits >> i) & 1) != 0;
    }

    // Second copy (top-right and bottom-left)
    for i in 0..8 {
        modules[8][size - 1 - i] = ((bits >> i) & 1) != 0;
    }
    for i in 8..15 {
        modules[size - 15 + i][8] = ((bits >> i) & 1) != 0;
    }
    modules[size - 8][8] = true;
}

fn draw_version_bits(version: usize, modules: &mut [Vec<bool>]) {
    let mut rem = version as u32;
    for _ in 0..12 {
        rem = (rem << 1) ^ (((rem >> 11) & 1) * 0x1f25);
    }
    let bits = ((version as u32) << 12) | rem;
    let size = modules.len();
    for i in 0..18 {
        let dark = ((bits >> i) & 1) != 0;
        let a = size - 11 + (i % 3);
        let b = i / 3;
        modules[b][a] = dark;
        modules[a][b] = dark;
    }
}

fn penalty_score(modules: &[Vec<bool>]) -> u32 {
    let size = modules.len();
    let mut penalty = 0u32;

    // Rule 1: runs of 5+ same color in rows and columns
    for row in modules.iter().take(size) {
        let mut run_color = row[0];
        let mut run_len = 1u32;
        for &cell in row.iter().take(size).skip(1) {
            if cell == run_color {
                run_len += 1;
                if run_len == 5 {
                    penalty += 3;
                } else if run_len > 5 {
                    penalty += 1;
                }
            } else {
                run_color = cell;
                run_len = 1;
            }
        }
    }
    for x in 0..size {
        let mut run_color = modules[0][x];
        let mut run_len = 1u32;
        for row in modules.iter().skip(1) {
            if row[x] == run_color {
                run_len += 1;
                if run_len == 5 {
                    penalty += 3;
                } else if run_len > 5 {
                    penalty += 1;
                }
            } else {
                run_color = row[x];
                run_len = 1;
            }
        }
    }

    // Rule 2: 2x2 blocks of same color
    for y in 0..size - 1 {
        for x in 0..size - 1 {
            let c = modules[y][x];
            if c == modules[y][x + 1] && c == modules[y + 1][x] && c == modules[y + 1][x + 1] {
                penalty += 3;
            }
        }
    }

    // Rule 4: balance of dark modules
    let dark_count: usize = modules
        .iter()
        .flat_map(|r| r.iter())
        .filter(|&&b| b)
        .count();
    let total = size * size;
    let k = ((dark_count * 20).abs_diff(total * 10)) / total;
    penalty += (k as u32) * 10;
    penalty
}

/// Renders a dark-on-light QR matrix using compact UTF-8 half-block characters
/// (`█`, `▀`, `▄`, ` `) with a white quiet zone so both dark and light terminals
/// scan cleanly on iPhone Camera / Pie iOS scanner.
fn render_half_blocks(modules: &[Vec<bool>], border: usize) -> String {
    let size = modules.len();
    let full = size + border * 2;
    let is_light = |x: usize, y: usize| -> bool {
        if x < border || y < border || x >= border + size || y >= border + size {
            true
        } else {
            !modules[y - border][x - border]
        }
    };

    let mut out = String::new();
    let mut y = 0;
    while y < full {
        for x in 0..full {
            let top_light = is_light(x, y);
            let bot_light = if y + 1 < full {
                is_light(x, y + 1)
            } else {
                true
            };
            let ch = match (top_light, bot_light) {
                (true, true) => '█',
                (true, false) => '▀',
                (false, true) => '▄',
                (false, false) => ' ',
            };
            out.push(ch);
        }
        out.push('\n');
        y += 2;
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn encodes_long_pairing_uri_with_valid_finder_patterns() {
        let uri = "pie-pair://v1?host=4b29aa4f-7fcb-4b21-9633-2f01f76fc457&code=804967&exp=1797959897988&pin=sha256%3A0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef&route=https%3A%2F%2F192.168.1.42%3A7432&route=https%3A%2F%2Fmac.tail123.ts.net%3A7432";
        let matrix = encode_qr_byte_l(uri.as_bytes()).expect("should fit in <= v14");
        assert!(matrix.len() >= 45);
        // Top-left 7x7 finder corners must be dark, inner ring light, center dark.
        assert!(matrix[0][0]);
        assert!(matrix[0][6]);
        assert!(matrix[6][0]);
        assert!(!matrix[1][1]);
        assert!(matrix[3][3]);

        let rendered = render_terminal_qr(uri).expect("render");
        assert!(rendered.contains('█'));
        assert!(rendered.contains('▀') || rendered.contains('▄'));
    }
}
