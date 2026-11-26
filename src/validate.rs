//! Final-answer validation, injected into the harness loop by the server.
//!
//! The engine itself stays task-agnostic: it only knows the
//! [`FinalAnswerValidator`] trait. This module is where the *deployment's*
//! output contract is enforced mechanically — the agent can ignore the
//! system prompt's format instructions, but it cannot ship a final answer
//! whose YAML does not parse.

use serde_json::Value;

/// Checks a session's final answer text before the session may reach
/// `Completed`. Returning `Err` fails the session with the given reason.
pub trait FinalAnswerValidator: Send + Sync {
    fn validate(&self, answer: &str) -> Result<(), String>;
}

/// Enforces the Cube-modeling output contract from the system prompt:
/// a JSON array of `{organization, user, entity, file_name, yaml}` objects,
/// where every `yaml` string parses as YAML and the three UUID fields look
/// like UUIDs.
pub struct CubeYamlValidator;

impl FinalAnswerValidator for CubeYamlValidator {
    fn validate(&self, answer: &str) -> Result<(), String> {
        let parsed: Value = serde_json::from_str(answer)
            .map_err(|e| format!("final answer is not valid JSON: {e}"))?;
        let files = parsed
            .as_array()
            .ok_or_else(|| "final answer must be a JSON array".to_string())?;
        if files.is_empty() {
            return Err("final answer array is empty".to_string());
        }

        // The UUID triple identifies the request URI; every file must carry
        // the same one (the result endpoint lifts it from the first file).
        let mut expected_triple: Option<[String; 3]> = None;

        for (index, file) in files.iter().enumerate() {
            let context = format!("file #{index}");
            let object = file
                .as_object()
                .ok_or_else(|| format!("{context}: element is not a JSON object"))?;

            let mut triple: [String; 3] = std::array::from_fn(|_| String::new());
            for (slot, key) in ["organization", "user", "entity"].into_iter().enumerate() {
                let value = object
                    .get(key)
                    .and_then(Value::as_str)
                    .ok_or_else(|| format!("{context}: missing string field `{key}`"))?;
                if !looks_like_uuid(value) {
                    return Err(format!(
                        "{context}: `{key}` is not a UUID: {value:?}"
                    ));
                }
                triple[slot] = value.to_string();
            }
            match &expected_triple {
                Some(expected) if *expected != triple => {
                    return Err(format!(
                        "{context}: UUID triple differs from earlier files"
                    ));
                }
                _ => expected_triple = Some(triple),
            }

            let file_name = object
                .get("file_name")
                .and_then(Value::as_str)
                .ok_or_else(|| format!("{context}: missing string field `file_name`"))?;
            if !(file_name.ends_with(".yml") || file_name.ends_with(".yaml")) {
                return Err(format!(
                    "{context}: `file_name` must end in .yml or .yaml: {file_name:?}"
                ));
            }

            let yaml = object
                .get("yaml")
                .and_then(Value::as_str)
                .ok_or_else(|| format!("{context}: missing string field `yaml`"))?;
            // Comments are stripped by YAML parsing, so the description
            // comment can only be verified on the raw text: line 1 must be
            // a substantive `# ...` natural-language description (see the
            // system prompt's Output contract).
            check_description_comment(yaml).map_err(|e| format!("{context} ({file_name}): {e}"))?;
            serde_yaml::from_str::<serde_yaml::Value>(yaml).map_err(|e| {
                format!("{context} ({file_name}): `yaml` is not valid YAML: {e}")
            })?;
        }

        Ok(())
    }
}

/// The first line of every emitted schema must be a natural-language
/// description comment (`# ...`). Retrieval later in the pipeline keys off
/// these comments, and YAML parsers discard comments — so this is checked
/// on the raw text, before parsing.
pub(crate) fn check_description_comment(yaml: &str) -> Result<(), String> {
    const MIN_CHARS: usize = 12;
    let first_line = yaml.lines().next().unwrap_or("").trim();
    let text = first_line.trim_start_matches('#').trim();
    if first_line.starts_with('#') && text.chars().count() >= MIN_CHARS {
        Ok(())
    } else {
        Err(format!(
            "`yaml` must begin with a natural-language description comment, \
             e.g. `# description: <what this schema contains and what it is for>` \
             (first line, at least {MIN_CHARS} characters)"
        ))
    }
}

/// `xxxxxxxx-xxxx-xxxx-xxxx-xxxxxxxxxxxx`, any hex case.
fn looks_like_uuid(value: &str) -> bool {
    let mut groups = value.split('-');
    let lengths = [8, 4, 4, 4, 12];
    lengths.iter().all(|&len| {
        groups
            .next()
            .is_some_and(|g| g.len() == len && g.chars().all(|c| c.is_ascii_hexdigit()))
    }) && groups.next().is_none()
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    const ORG: &str = "123e4567-e89b-12d3-a456-426614174000";
    const USER: &str = "9f1c2a4e-7b3d-4c5e-9a0b-1d2e3f4a5b6c";
    const ENTITY: &str = "aaaaaaaa-1111-2222-3333-444444444444";

    fn good_file(yaml: &str) -> Value {
        json!({
            "organization": ORG,
            "user": USER,
            "entity": ENTITY,
            "file_name": "orders.yml",
            "yaml": yaml,
        })
    }

    fn valid_answer() -> String {
        json!([good_file(
            "# description: Orders cube with revenue measures and status dimensions.\ncubes:\n  - name: orders\n",
        )])
        .to_string()
    }

    #[test]
    fn accepts_valid_answer() {
        CubeYamlValidator.validate(&valid_answer()).unwrap();
    }

    #[test]
    fn rejects_non_json_and_non_array() {
        assert!(CubeYamlValidator.validate("not json").is_err());
        assert!(CubeYamlValidator.validate("{}").is_err());
        assert!(CubeYamlValidator.validate("[]").is_err());
    }

    #[test]
    fn rejects_invalid_yaml_in_one_file() {
        let answer = json!([
            good_file("cubes:\n  - name: ok\n"),
            good_file("cubes:\n\t- bad indent\n"),
        ])
        .to_string();
        let err = CubeYamlValidator.validate(&answer).unwrap_err();
        assert!(err.contains("orders.yml"), "error names the file: {err}");
    }

    #[test]
    fn rejects_inconsistent_uuid_triple_across_files() {
        let other = json!({
            "organization": "123e4567-e89b-12d3-a456-426614174001",
            "user": USER,
            "entity": ENTITY,
            "file_name": "b.yml",
            "yaml": "cubes: []",
        });
        let answer = json!([good_file("cubes: []"), other]).to_string();
        assert!(CubeYamlValidator.validate(&answer).is_err());
    }

    #[test]
    fn rejects_missing_key_and_bad_uuid() {
        let mut file = good_file("cubes: []");
        file.as_object_mut().unwrap().remove("entity");
        assert!(CubeYamlValidator.validate(&json!([file]).to_string()).is_err());

        let mut file = good_file("cubes: []");
        file["organization"] = json!("not-a-uuid");
        assert!(CubeYamlValidator.validate(&json!([file]).to_string()).is_err());
    }

    #[test]
    fn rejects_bad_file_name() {
        let mut file = good_file("cubes: []");
        file["file_name"] = json!("orders.json");
        assert!(CubeYamlValidator.validate(&json!([file]).to_string()).is_err());
    }

    #[test]
    fn rejects_missing_or_trivial_description_comment() {
        // No comment at all.
        let err = CubeYamlValidator
            .validate(&json!([good_file("cubes: []")]).to_string())
            .unwrap_err();
        assert!(err.contains("description comment"), "error explains: {err}");
        assert!(err.contains("orders.yml"), "error names the file: {err}");

        // Comment too short to be a useful description.
        assert!(CubeYamlValidator
            .validate(&json!([good_file("# orders\ncubes: []")]).to_string())
            .is_err());
    }

    #[test]
    fn accepts_leading_description_comment() {
        let yaml = "# description: Monthly revenue rollups for the orders cube.\ncubes:\n  - name: orders\n";
        CubeYamlValidator.validate(&json!([good_file(yaml)]).to_string()).unwrap();
    }

    #[test]
    fn uuid_shape_check() {
        assert!(looks_like_uuid(ORG));
        assert!(looks_like_uuid("ABCDEF01-2345-6789-ABCD-EF0123456789"));
        assert!(!looks_like_uuid("nope"));
        assert!(!looks_like_uuid("123e4567-e89b-12d3-a456"));
        assert!(!looks_like_uuid("123e4567-e89b-12d3-a456-426614174000-extra"));
    }
}
