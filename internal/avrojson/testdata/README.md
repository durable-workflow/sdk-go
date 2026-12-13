# Avro JSON Value vectors

`avro-json-value-v1.json` is an unmodified copy of
`tests/Fixtures/Codec/avro-json-value-v1.json` from
[durable-workflow/server](https://github.com/durable-workflow/server/blob/dadc8e016634b5acc52d6dfe80f44b8ab234a5e8/tests/Fixtures/Codec/avro-json-value-v1.json),
last changed in server commit `dadc8e016634b5acc52d6dfe80f44b8ab234a5e8`.

- File SHA-256 `4e92cd40b63e946b6761ea5ca8fc85257ebe92df7af665e1e52f803b1e7e606f`
- 26 valid datums with their exact single-object wire bytes
- 40 refusals with the Server's error names

`TestVendoredVectorsArePinned` checks the digest. Never edit the file here:
change the Server fixture first and copy the new bytes into every official
binding.
