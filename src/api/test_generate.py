"""The canonical schema uses both flow YAML and block YAML."""
import importlib.util
from pathlib import Path
import tempfile
import unittest
import yaml

spec = importlib.util.spec_from_file_location("api_generator", Path(__file__).with_name("generate.py"))
generator = importlib.util.module_from_spec(spec)
spec.loader.exec_module(generator)


class DictionaryPropertiesTest(unittest.TestCase):
    def test_typed_dictionary_values(self):
        for schema, expected in [
            (["type: string"], "String"),
            (["type: integer"], "i64"),
            (["$ref: '#/components/schemas/Service'"], "Service"),
            (["type: array", "items:", "  type: string"], "Vec<String>"),
            (["type: object", "additionalProperties:", "  type: boolean"],
             "std::collections::BTreeMap<String, bool>"),
        ]:
            with self.subTest(schema=schema):
                block = ["          type: object", "          additionalProperties:"]
                block.extend("            " + line for line in schema)
                block.append("          description: A typed dictionary")
                self.assertEqual(
                    generator.property_type(block),
                    f"std::collections::BTreeMap<String, {expected}>",
                )

    def test_untyped_dictionary_is_not_silently_accepted(self):
        for declaration in ["additionalProperties: true", "additionalProperties: false"]:
            with self.subTest(declaration=declaration):
                with self.assertRaisesRegex(ValueError, "additionalProperties"):
                    generator.property_type(["          type: object", "          " + declaration])


class GenerationTest(unittest.TestCase):
    def test_flow_and_block_yaml_preserve_arrays_maps_and_scalar_unions(self):
        schemas = {
            "Labels": {"type": "object", "additionalProperties": {"type": "string"}},
            "Port": {"oneOf": [{"type": "integer"}, {"type": "string"}]},
            "Config": {"type": "object", "properties": {
                "labels": {"$ref": "#/components/schemas/Labels"},
                "ports": {"type": "array", "items": {"$ref": "#/components/schemas/Port"}},
            }},
        }
        original = generator.SCHEMA
        try:
            with tempfile.TemporaryDirectory() as directory:
                generator.SCHEMA = Path(directory) / "schema.yaml"
                outputs = []
                for flow in (False, True):
                    generator.SCHEMA.write_text(yaml.safe_dump(
                        {"components": {"schemas": schemas}}, default_flow_style=flow))
                    outputs.append(generator.generate())
                self.assertEqual(*outputs)
                self.assertIn("pub ports: Option<Vec<Port>>", outputs[0])
                self.assertIn("pub type Labels = std::collections::BTreeMap<String, String>;", outputs[0])
                self.assertIn("#[serde(untagged)]\npub enum Port", outputs[0])
                self.assertIn("Integer(i64)", outputs[0])
                self.assertIn("String(String)", outputs[0])
        finally:
            generator.SCHEMA = original


if __name__ == "__main__":
    unittest.main()
