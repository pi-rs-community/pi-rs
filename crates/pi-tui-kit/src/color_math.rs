use std::collections::BTreeSet;

use ratatui_core::style::Color;
use serde_json::Value;

#[derive(Clone, Debug)]
pub enum RawColorValue {
    Default,
    Indexed(u8),
    Text(String),
}

pub fn resolve_var_ref(
    value: &Value,
    vars: &serde_json::Map<String, Value>,
    visited: &mut BTreeSet<String>,
) -> Result<RawColorValue, String> {
    if let Some(index) = value.as_u64() {
        let index = u8::try_from(index)
            .map_err(|_| format!("ANSI color index must be 0..=255, got {index}"))?;
        return Ok(RawColorValue::Indexed(index));
    }
    let Some(text) = value.as_str() else {
        return Err(format!(
            "theme color must be string or integer, got {value}"
        ));
    };
    if text.is_empty() {
        return Ok(RawColorValue::Default);
    }
    let lower = text.to_ascii_lowercase();
    if text.starts_with('#') || lower.starts_with("okhsl(") || lower.starts_with("oklch(") {
        return Ok(RawColorValue::Text(text.to_string()));
    }
    if !visited.insert(text.to_string()) {
        return Err(format!("circular variable reference detected: {text}"));
    }
    let Some(next) = vars.get(text) else {
        return Err(format!("variable reference not found: {text}"));
    };
    let resolved = resolve_var_ref(next, vars, visited)?;
    visited.remove(text);
    Ok(resolved)
}

pub fn parse_color_str(input: &str) -> Result<Color, String> {
    let trimmed = input.trim();
    if let Some(hex) = trimmed.strip_prefix('#') {
        return parse_hex_color(hex);
    }
    let lower = trimmed.to_ascii_lowercase();
    if lower.starts_with("okhsl(") && trimmed.ends_with(')') {
        let inner = &trimmed[6..trimmed.len() - 1];
        return parse_okhsl(inner);
    }
    if lower.starts_with("oklch(") && trimmed.ends_with(')') {
        let inner = &trimmed[6..trimmed.len() - 1];
        return parse_oklch(inner);
    }
    Err(format!("invalid color value: {input}"))
}

pub fn parse_theme_color(value: &RawColorValue) -> Result<Option<Color>, String> {
    match value {
        RawColorValue::Default => Ok(None),
        RawColorValue::Indexed(index) => Ok(Some(Color::Indexed(*index))),
        RawColorValue::Text(text) => parse_color_str(text).map(Some),
    }
}

fn parse_hex_color(hex: &str) -> Result<Color, String> {
    match hex.len() {
        3 => {
            let r =
                u8::from_str_radix(&hex[0..1], 16).map_err(|_| format!("invalid hex #{hex}"))?;
            let g =
                u8::from_str_radix(&hex[1..2], 16).map_err(|_| format!("invalid hex #{hex}"))?;
            let b =
                u8::from_str_radix(&hex[2..3], 16).map_err(|_| format!("invalid hex #{hex}"))?;
            Ok(Color::Rgb(r * 17, g * 17, b * 17))
        }
        6 => {
            let r =
                u8::from_str_radix(&hex[0..2], 16).map_err(|_| format!("invalid hex #{hex}"))?;
            let g =
                u8::from_str_radix(&hex[2..4], 16).map_err(|_| format!("invalid hex #{hex}"))?;
            let b =
                u8::from_str_radix(&hex[4..6], 16).map_err(|_| format!("invalid hex #{hex}"))?;
            Ok(Color::Rgb(r, g, b))
        }
        _ => Err(format!("invalid hex color #{hex}")),
    }
}

fn parse_number_unit(token: &str, suffix: &str) -> Result<(f64, bool), String> {
    let lower = token.to_ascii_lowercase();
    let (num_str, has_suffix) = if let Some(stripped) = lower.strip_suffix(suffix) {
        (&token[..stripped.len()], true)
    } else {
        (token, false)
    };
    let value = num_str
        .parse::<f64>()
        .map_err(|_| format!("invalid color channel '{token}'"))?;
    if !value.is_finite() {
        return Err(format!("non-finite color channel '{token}'"));
    }
    Ok((value, has_suffix))
}

fn parse_okhsl(inner: &str) -> Result<Color, String> {
    let parts = inner.split_whitespace().collect::<Vec<_>>();
    if parts.len() != 3 {
        return Err(format!("invalid okhsl({inner})"));
    }
    let (h, _) = parse_number_unit(parts[0], "deg")?;
    let (s_raw, s_pct) = parse_number_unit(parts[1], "%")?;
    let (l_raw, l_pct) = parse_number_unit(parts[2], "%")?;
    let s = if s_pct { s_raw / 100.0 } else { s_raw };
    let l = if l_pct { l_raw / 100.0 } else { l_raw };
    if !(0.0..=1.0).contains(&s) {
        return Err(format!("s must be between 0 and 1: {s}"));
    }
    if !(0.0..=1.0).contains(&l) {
        return Err(format!("l must be between 0 and 1: {l}"));
    }
    let (r, g, b) = okhsl_to_rgb(h, s, l);
    Ok(Color::Rgb(r, g, b))
}

fn parse_oklch(inner: &str) -> Result<Color, String> {
    let parts = inner.split_whitespace().collect::<Vec<_>>();
    if parts.len() != 3 {
        return Err(format!("invalid oklch({inner})"));
    }
    let (l_raw, l_pct) = parse_number_unit(parts[0], "%")?;
    let (c, has_pct) = parse_number_unit(parts[1], "%")?;
    if has_pct {
        return Err(format!("invalid oklch chroma '{}'", parts[1]));
    }
    let (h, _) = parse_number_unit(parts[2], "deg")?;
    let l = if l_pct { l_raw / 100.0 } else { l_raw };
    if !(0.0..=1.0).contains(&l) {
        return Err(format!("l must be between 0 and 1: {l}"));
    }
    if c < 0.0 {
        return Err(format!("c must not be negative: {c}"));
    }
    let hue = ((h % 360.0) + 360.0) % 360.0;
    let (r, g, b) = oklch_to_rgb(l, c, hue);
    Ok(Color::Rgb(r, g, b))
}

// ============================================================================
// Björn Ottosson OKLab / OKHSL / OKLCH <-> sRGB (ported 1:1 from legacy/pi)
// ============================================================================

type Vec3 = [f64; 3];
type Mat3 = [Vec3; 3];

const LINEAR_SRGB_TO_LMS: Mat3 = [
    [
        0.412_221_469_470_762_9,
        0.536_332_537_261_734_9,
        0.051_445_993_267_502_2,
    ],
    [
        0.211_903_495_817_825_1,
        0.680_699_550_645_234_4,
        0.107_396_953_536_940_5,
    ],
    [
        0.088_302_459_190_056_4,
        0.281_718_839_136_121_5,
        0.629_978_701_673_822_2,
    ],
];

const LMS_TO_LAB: Mat3 = [
    [
        0.210_454_268_309_314,
        0.793_617_774_702_305,
        -0.004_072_043_011_619_3,
    ],
    [
        1.977_998_532_431_168_4,
        -2.428_592_242_048_58,
        0.450_593_709_617_411,
    ],
    [
        0.025_904_042_465_547_8,
        0.782_771_712_457_529_6,
        -0.808_675_754_923_077_4,
    ],
];

const LAB_TO_LMS: Mat3 = [
    [1.0, 0.396_337_777_376_174_9, 0.215_803_757_309_913_6],
    [1.0, -0.105_561_345_815_658_6, -0.063_854_172_825_813_3],
    [1.0, -0.089_484_177_529_811_9, -1.291_485_548_019_409_2],
];

const LMS_TO_LINEAR_SRGB: Mat3 = [
    [
        4.076_741_636_075_958,
        -3.307_711_539_258_063,
        0.230_969_903_182_104_3,
    ],
    [
        -1.268_437_973_285_031_5,
        2.609_757_349_287_688,
        -0.341_319_376_002_657,
    ],
    [
        -0.004_196_076_138_675_6,
        -0.703_418_617_935_936_2,
        1.707_614_694_074_611_7,
    ],
];

const SATURATION_FIT: [([f64; 2], [f64; 5]); 3] = [
    (
        [-1.881_703_1, -0.809_365_01],
        [
            1.190_862_77,
            1.765_767_28,
            0.596_626_41,
            0.755_151_97,
            0.567_712_45,
        ],
    ),
    (
        [1.814_440_8, -1.194_452_67],
        [
            0.739_565_15,
            -0.459_544_04,
            0.082_854_27,
            0.125_410_73,
            -0.145_032_04,
        ],
    ),
    (
        [0.131_107_58, 1.813_339_71],
        [
            1.357_336_52,
            -0.009_157_99,
            -1.151_302_1,
            -0.505_596_06,
            0.006_921_67,
        ],
    ),
];

const K1: f64 = 0.206;
const K2: f64 = 0.03;
const K3: f64 = (1.0 + K1) / (1.0 + K2);

fn mat_mul(m: &Mat3, [x, y, z]: Vec3) -> Vec3 {
    [
        m[0][0] * x + m[0][1] * y + m[0][2] * z,
        m[1][0] * x + m[1][1] * y + m[1][2] * z,
        m[2][0] * x + m[2][1] * y + m[2][2] * z,
    ]
}

pub fn oklab_to_okhsl_lightness(x: f64) -> f64 {
    0.5 * (K3 * x - K1 + ((K3 * x - K1).powi(2) + 4.0 * K2 * K3 * x).sqrt())
}

fn okhsl_to_oklab_lightness(x: f64) -> f64 {
    (x * x + K1 * x) / (K3 * (x + K2))
}

fn linear_to_srgb(value: f64) -> f64 {
    if value > 0.003_130_8 {
        1.055 * value.powf(1.0 / 2.4) - 0.055
    } else {
        12.92 * value
    }
}

fn srgb_to_linear(value: f64) -> f64 {
    if value <= 0.040_45 {
        value / 12.92
    } else {
        ((value + 0.055) / 1.055).powf(2.4)
    }
}

fn oklab_to_linear_srgb(lab: Vec3) -> Vec3 {
    let lms = mat_mul(&LAB_TO_LMS, lab);
    mat_mul(
        &LMS_TO_LINEAR_SRGB,
        [lms[0].powi(3), lms[1].powi(3), lms[2].powi(3)],
    )
}

pub fn rgb_to_oklab(r: u8, g: u8, b: u8) -> Vec3 {
    let linear = [
        srgb_to_linear(f64::from(r) / 255.0),
        srgb_to_linear(f64::from(g) / 255.0),
        srgb_to_linear(f64::from(b) / 255.0),
    ];
    let lms = mat_mul(&LINEAR_SRGB_TO_LMS, linear);
    mat_mul(&LMS_TO_LAB, [lms[0].cbrt(), lms[1].cbrt(), lms[2].cbrt()])
}

pub fn rgb_to_oklch(r: u8, g: u8, b: u8) -> (f64, f64, f64) {
    let [l, a, b_ch] = rgb_to_oklab(r, g, b);
    let c = a.hypot(b_ch);
    let h = if c < 1e-9 {
        0.0
    } else {
        (b_ch.atan2(a).to_degrees() + 360.0) % 360.0
    };
    (l, c, h)
}

pub fn rgb_to_okhsl(r: u8, g: u8, b: u8) -> (f64, f64, f64) {
    let [l_lab, lab_a, lab_b] = rgb_to_oklab(r, g, b);
    let chroma = lab_a.hypot(lab_b);
    let lightness = oklab_to_okhsl_lightness(l_lab);
    if chroma < 1e-9 || lightness <= 0.0 || lightness >= 1.0 {
        return (0.0, 0.0, lightness);
    }
    let hue = (lab_b.atan2(lab_a).to_degrees() + 360.0) % 360.0;
    let (c0, c_mid, c_max) = chroma_stops(l_lab, lab_a / chroma, lab_b / chroma);
    let saturation = if chroma < c_mid {
        let k1 = 0.8 * c0;
        0.8 * (chroma / (k1 + (1.0 - k1 / c_mid) * chroma))
    } else {
        let k1 = (0.2 * c_mid.powi(2) * 1.25_f64.powi(2)) / c0;
        let offset = chroma - c_mid;
        0.8 + 0.2 * (offset / (k1 + (1.0 - k1 / (c_max - c_mid)) * offset))
    };
    (hue, saturation.clamp(0.0, 1.0), lightness)
}

/// Quantize an sRGB triplet to the nearest xterm 256-color palette slot (16..=255).
pub fn quantize_rgb_to_256(r: u8, g: u8, b: u8) -> u8 {
    const CUBE: [u8; 6] = [0, 95, 135, 175, 215, 255];
    let nearest_cube = |v: u8| -> usize {
        CUBE.iter()
            .enumerate()
            .min_by_key(|(_, c)| v.abs_diff(**c))
            .map_or(0, |(idx, _)| idx)
    };
    let ri = nearest_cube(r);
    let gi = nearest_cube(g);
    let bi = nearest_cube(b);
    let cube_idx = 16 + (36 * ri + 6 * gi + bi) as u8;
    let dist_sq = |a: (u8, u8, u8), c: (u8, u8, u8)| -> i32 {
        let dr = i32::from(a.0) - i32::from(c.0);
        let dg = i32::from(a.1) - i32::from(c.1);
        let db = i32::from(a.2) - i32::from(c.2);
        dr * dr + dg * dg + db * db
    };
    let cube_rgb = (CUBE[ri], CUBE[gi], CUBE[bi]);
    let gray_avg = ((u16::from(r) + u16::from(g) + u16::from(b)) / 3) as u8;
    let gray_slot = ((i32::from(gray_avg) - 8).clamp(0, 230) as u8 + 5) / 10;
    let gray_slot = gray_slot.min(23);
    let gray_val = 8 + gray_slot * 10;
    let gray_idx = 232 + gray_slot;
    if dist_sq((r, g, b), (gray_val, gray_val, gray_val)) < dist_sq((r, g, b), cube_rgb) {
        gray_idx
    } else {
        cube_idx
    }
}

fn linear_srgb_to_rgb(linear: Vec3) -> (u8, u8, u8) {
    let channel = |v: f64| -> u8 { (linear_to_srgb(v).clamp(0.0, 1.0) * 255.0).round() as u8 };
    (channel(linear[0]), channel(linear[1]), channel(linear[2]))
}

fn lms_slopes(a: f64, b: f64) -> Vec3 {
    [
        LAB_TO_LMS[0][1] * a + LAB_TO_LMS[0][2] * b,
        LAB_TO_LMS[1][1] * a + LAB_TO_LMS[1][2] * b,
        LAB_TO_LMS[2][1] * a + LAB_TO_LMS[2][2] * b,
    ]
}

fn dot3(a: Vec3, b: Vec3) -> f64 {
    a[0] * b[0] + a[1] * b[1] + a[2] * b[2]
}

fn max_saturation(a: f64, b: f64) -> f64 {
    let channel = SATURATION_FIT
        .iter()
        .enumerate()
        .find_map(|(idx, ([x, y], _))| (idx == 2 || x * a + y * b > 1.0).then_some(idx))
        .unwrap_or(2);
    let [k0, k1, k2, k3, k4] = SATURATION_FIT[channel].1;
    let weights = LMS_TO_LINEAR_SRGB[channel];
    let saturation = k0 + k1 * a + k2 * b + k3 * a * a + k4 * a * b;
    let slopes = lms_slopes(a, b);
    let base = [
        1.0 + saturation * slopes[0],
        1.0 + saturation * slopes[1],
        1.0 + saturation * slopes[2],
    ];
    let f = dot3(weights, [base[0].powi(3), base[1].powi(3), base[2].powi(3)]);
    let f1 = dot3(
        weights,
        [
            3.0 * slopes[0] * base[0].powi(2),
            3.0 * slopes[1] * base[1].powi(2),
            3.0 * slopes[2] * base[2].powi(2),
        ],
    );
    let f2 = dot3(
        weights,
        [
            6.0 * slopes[0].powi(2) * base[0],
            6.0 * slopes[1].powi(2) * base[1],
            6.0 * slopes[2].powi(2) * base[2],
        ],
    );
    saturation - (f * f1) / (f1 * f1 - 0.5 * f * f2)
}

fn cusp(a: f64, b: f64) -> (f64, f64) {
    let saturation = max_saturation(a, b);
    let linear = oklab_to_linear_srgb([1.0, saturation * a, saturation * b]);
    let max_channel = linear[0].max(linear[1]).max(linear[2]);
    let lightness = (1.0 / max_channel).cbrt();
    (lightness, lightness * saturation)
}

fn max_chroma(a: f64, b: f64, lightness: f64, (cusp_l, cusp_c): (f64, f64)) -> f64 {
    if lightness <= cusp_l {
        return (cusp_c * lightness) / cusp_l;
    }
    let t = (cusp_c * (lightness - 1.0)) / (cusp_l - 1.0);
    let slopes = lms_slopes(a, b);
    let lms = [
        lightness + t * slopes[0],
        lightness + t * slopes[1],
        lightness + t * slopes[2],
    ];
    let cubes = [lms[0].powi(3), lms[1].powi(3), lms[2].powi(3)];
    let first = [
        3.0 * slopes[0] * lms[0].powi(2),
        3.0 * slopes[1] * lms[1].powi(2),
        3.0 * slopes[2] * lms[2].powi(2),
    ];
    let second = [
        6.0 * slopes[0].powi(2) * lms[0],
        6.0 * slopes[1].powi(2) * lms[1],
        6.0 * slopes[2].powi(2) * lms[2],
    ];
    let mut min_step = f64::MAX;
    for row in LMS_TO_LINEAR_SRGB {
        let f = dot3(row, cubes) - 1.0;
        let f1 = dot3(row, first);
        let f2 = dot3(row, second);
        let u = f1 / (f1 * f1 - 0.5 * f * f2);
        if u >= 0.0 {
            min_step = min_step.min(-f * u);
        }
    }
    t + min_step
}

fn chroma_stops(l: f64, a: f64, b: f64) -> (f64, f64, f64) {
    let peak = cusp(a, b);
    let c_max = max_chroma(a, b, l, peak);
    let denom = (l * (peak.1 / peak.0)).min((1.0 - l) * (peak.1 / (1.0 - peak.0)));
    let k = c_max / denom;
    let mid_s = 0.115_169_93
        + 1.0
            / (7.447_789_7
                + 4.159_012_4 * b
                + a * (-2.195_573_47
                    + 1.751_984_01 * b
                    + a * (-2.137_049_48 - 10.023_010_43 * b
                        + a * (-4.248_945_61 + 5.387_708_19 * b + 4.698_910_13 * a))));
    let mid_t = 0.112_396_42
        + 1.0
            / (1.613_203_2 - 0.681_243_79 * b
                + a * (0.403_706_12
                    + 0.901_481_23 * b
                    + a * (-0.270_879_43
                        + 0.612_239_9 * b
                        + a * (0.002_992_15 - 0.453_995_68 * b - 0.146_618_72 * a))));
    let c_mid = 0.9
        * k
        * (1.0 / (1.0 / (l * mid_s).powi(4) + 1.0 / ((1.0 - l) * mid_t).powi(4)))
            .sqrt()
            .sqrt();
    let c0 = (1.0 / (1.0 / (l * 0.4).powi(2) + 1.0 / ((1.0 - l) * 0.8).powi(2))).sqrt();
    (c0, c_mid, c_max)
}

pub fn okhsl_to_rgb(hue: f64, saturation: f64, lightness: f64) -> (u8, u8, u8) {
    let l = okhsl_to_oklab_lightness(lightness);
    let lab = if l > 0.0 && l < 1.0 && saturation > 0.0 {
        let angle = (2.0 * std::f64::consts::PI * (((hue % 360.0) + 360.0) % 360.0)) / 360.0;
        let a = angle.cos();
        let b = angle.sin();
        let (c0, c_mid, c_max) = chroma_stops(l, a, b);
        let chroma = if saturation < 0.8 {
            let t = 1.25 * saturation;
            let k1 = 0.8 * c0;
            (t * k1) / (1.0 - (1.0 - k1 / c_mid) * t)
        } else {
            let t = 5.0 * (saturation - 0.8);
            let k1 = (0.2 * c_mid.powi(2) * 1.25_f64.powi(2)) / c0;
            c_mid + (t * k1) / (1.0 - (1.0 - k1 / (c_max - c_mid)) * t)
        };
        [l, chroma * a, chroma * b]
    } else {
        [l, 0.0, 0.0]
    };
    linear_srgb_to_rgb(oklab_to_linear_srgb(lab))
}

fn is_in_srgb_gamut(linear: Vec3) -> bool {
    const EPS: f64 = 1e-7;
    linear.iter().all(|&c| (-EPS..=1.0 + EPS).contains(&c))
}

pub fn oklch_to_rgb(l: f64, c: f64, h: f64) -> (u8, u8, u8) {
    let radians = h.to_radians();
    let cos = radians.cos();
    let sin = radians.sin();
    let at_chroma = |chroma: f64| oklab_to_linear_srgb([l, chroma * cos, chroma * sin]);
    let direct = at_chroma(c);
    if is_in_srgb_gamut(direct) {
        return linear_srgb_to_rgb(direct);
    }
    let mut linear = at_chroma(0.0);
    let mut low = 0.0;
    let mut high = c;
    for _ in 0..20 {
        let mid = 0.5 * (low + high);
        let candidate = at_chroma(mid);
        if is_in_srgb_gamut(candidate) {
            low = mid;
            linear = candidate;
        } else {
            high = mid;
        }
    }
    linear_srgb_to_rgb(linear)
}

pub fn indexed_to_rgb(index: u8) -> (u8, u8, u8) {
    const CUBE: [u8; 6] = [0, 95, 135, 175, 215, 255];
    if index < 16 {
        return (128, 128, 128);
    }
    if index < 232 {
        let cube = usize::from(index - 16);
        return (CUBE[cube / 36], CUBE[(cube % 36) / 6], CUBE[cube % 6]);
    }
    let gray = 8 + (index - 232) * 10;
    (gray, gray, gray)
}
