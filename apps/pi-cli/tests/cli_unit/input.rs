use pi_cli::test_support::input::{prepare_input, resolve_input};
use pi_media::image::ImagePolicy;
use pi_media::image::encode_rgba_png;
use pi_session::SessionInput;

#[test]
fn combines_stdin_files_images_and_prompt_in_pi_order() {
    let dir = tempfile::tempdir().unwrap();
    std::fs::write(dir.path().join("notes.md"), "\u{feff}notes").unwrap();
    let png = encode_rgba_png(1, 1, vec![1, 2, 3, 255]).unwrap();
    std::fs::write(dir.path().join("image with spaces.bin"), &png).unwrap();
    let arguments = ["compare", "@notes.md", "@image with spaces.bin", "these"].map(String::from);
    let result = prepare_input(
        &arguments,
        Some("stdin\n"),
        dir.path(),
        &ImagePolicy::default(),
    )
    .unwrap()
    .unwrap();
    assert_eq!(
        result.text(),
        format!(
            "stdin\n<file name=\"{}\">\nnotes\n</file>\n<file name=\"{}\"></file>\ncompare these",
            dir.path().join("notes.md").display(),
            dir.path().join("image with spaces.bin").display()
        )
    );
    assert_eq!(result.images().len(), 1);
    assert_eq!(result.images()[0].mime_type, "image/png");
}

#[test]
fn image_only_missing_empty_and_corrupt_inputs() {
    let dir = tempfile::tempdir().unwrap();
    let png = encode_rgba_png(1, 1, vec![1, 2, 3, 255]).unwrap();
    std::fs::write(dir.path().join("a.png"), png).unwrap();
    let prepare = |file: &str| {
        prepare_input(
            &[file.to_string()],
            None,
            dir.path(),
            &ImagePolicy::default(),
        )
    };
    assert_eq!(prepare("@a.png").unwrap().unwrap().images().len(), 1);
    assert!(
        prepare("@missing.png")
            .unwrap_err()
            .contains("File not found")
    );
    assert!(prepare("@").is_err());
    assert!(prepare("@.").is_err());
    std::fs::write(dir.path().join("empty"), []).unwrap();
    assert!(prepare("@empty").unwrap().is_none());
    std::fs::write(dir.path().join("broken.gif"), b"GIF89a broken").unwrap();
    let omitted = prepare("@broken.gif").unwrap().unwrap();
    assert!(omitted.images().is_empty());
    assert!(omitted.text().contains("[Image omitted:"));
}

#[test]
fn unsafe_image_attachment_is_omitted_but_deferred_resize_preserves_its_bytes() {
    use base64::Engine as _;

    let dir = tempfile::tempdir().unwrap();
    let png = encode_rgba_png(4, 2, vec![255; 4 * 2 * 4]).unwrap();
    std::fs::write(dir.path().join("valid.png"), &png).unwrap();
    for auto_resize in [true, false] {
        let input = prepare_input(
            &["@valid.png".to_string()],
            None,
            dir.path(),
            &ImagePolicy {
                auto_resize,
                max_encoded_bytes: 1,
                ..ImagePolicy::default()
            },
        )
        .unwrap()
        .unwrap();
        if auto_resize {
            assert!(input.images().is_empty());
            assert!(input.text().contains("[Image omitted:"));
        } else {
            assert_eq!(input.images().len(), 1);
            assert_eq!(input.images()[0].mime_type, "image/png");
            assert_eq!(
                base64::engine::general_purpose::STANDARD
                    .decode(&input.images()[0].data)
                    .unwrap(),
                png
            );
            assert!(!input.text().contains("Image omitted"));
            assert!(!input.text().contains("displayed at"));
        }
    }
}

#[test]
fn honors_resize_policy_and_parent_relative_paths() {
    let dir = tempfile::tempdir().unwrap();
    let child = dir.path().join("child");
    std::fs::create_dir(&child).unwrap();
    std::fs::write(
        dir.path().join("large.png"),
        encode_rgba_png(3000, 1, vec![255; 3000 * 4]).unwrap(),
    )
    .unwrap();
    for auto_resize in [false, true] {
        let input = prepare_input(
            &["@../large.png".to_string()],
            None,
            &child,
            &ImagePolicy {
                auto_resize,
                ..ImagePolicy::default()
            },
        )
        .unwrap()
        .unwrap();
        assert_eq!(input.text().contains("displayed at 2000x1"), auto_resize);
        assert_eq!(input.images().len(), 1);
    }
}

#[test]
fn expands_botmux_text_file_prompt_with_pi_markup() {
    let directory = tempfile::tempdir().unwrap();
    let prompt_path = directory.path().join("long prompt.md");
    std::fs::write(&prompt_path, "\u{feff}# Task\n\nDo the work.").unwrap();

    assert_eq!(
        resolve_input(
            &["@long prompt.md".to_string()],
            directory.path(),
            true,
            true,
        )
        .unwrap()
        .as_ref()
        .map(SessionInput::text),
        Some(
            format!(
                "<file name=\"{}\">\n# Task\n\nDo the work.\n</file>\n",
                prompt_path.display()
            )
            .as_str()
        )
    );
}
