package avro

// SchemaJSON is the fixed durable_workflow.protocol.Value schema, byte for
// byte as published in schema/durable_workflow.protocol.Value.v1.avsc.
const SchemaJSON = `{"type":"record","name":"Value","namespace":"durable_workflow.protocol",` +
	`"fields":[{"name":"value","type":["null",` +
	`{"type":"record","name":"BooleanValue","fields":[{"name":"boolean","type":"boolean"}]},` +
	`{"type":"record","name":"LongValue","fields":[{"name":"long","type":"long"}]},` +
	`{"type":"record","name":"DoubleValue","fields":[{"name":"double","type":"double"}]},` +
	`{"type":"record","name":"BytesValue","fields":[{"name":"bytes","type":"bytes"}]},` +
	`{"type":"record","name":"StringValue","fields":[{"name":"string","type":"string"}]},` +
	`{"type":"record","name":"ArrayValue","fields":[{"name":"items",` +
	`"type":{"type":"array","items":"Value"}}]},` +
	`{"type":"record","name":"MapValue","fields":[{"name":"entries",` +
	`"type":{"type":"map","values":"Value"}}]}]}]}`

// SchemaFingerprint is the CRC-64-AVRO fingerprint of the Value schema's
// parsing canonical form, in the little-endian byte order written to frames.
var SchemaFingerprint = [8]byte{0xe2, 0xa3, 0x3d, 0xff, 0x55, 0x80, 0x22, 0x37}

// protectedValueFingerprint identifies the protected (encrypted) Value
// schema. Its frames are recognised and refused rather than misreported as
// an unknown schema.
var protectedValueFingerprint = [8]byte{0x0b, 0xa7, 0x0c, 0x3f, 0xd6, 0xc3, 0x11, 0xca}

// singleObjectMagic starts every Avro single-object frame.
var singleObjectMagic = [2]byte{0xc3, 0x01}

// frameHeaderLen is the length of the magic plus the fingerprint.
const frameHeaderLen = 10

// MaxDepth is the deepest nesting of arrays and maps the codec encodes or
// decodes. Deeper values are refused, which bounds stack use on hostile input.
const MaxDepth = 1024

// Union branch indexes of the Value schema, in schema order.
const (
	branchNull = iota
	branchBoolean
	branchLong
	branchDouble
	branchBytes
	branchString
	branchArray
	branchMap
	branchCount
)
