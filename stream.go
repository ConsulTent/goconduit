package goconduit

// StreamChunk is one bounded slice of a streamed byte sequence. Bytes are
// base64 (std encoding). A stream is an ordered sequence of chunk messages
// (Seq strictly increasing from 0) followed by a trailer message of type
// <T>.done.
type StreamChunk struct {
	Seq    int    `json:"seq"`
	Base64 string `json:"b64"`
}

// StreamError is the trailer a failed stream sends instead of <T>.done.
type StreamError struct {
	Message string `json:"message"`
}

// The reply suffixes reserved by HandleStream / StreamCall.
const (
	StreamChunkSuffix = ".chunk"
	StreamDoneSuffix  = ".done"
	StreamErrorSuffix = ".error"
)

// DefaultStreamChunkSize is the default number of RAW bytes per chunk,
// before base64 encoding (~4/3 overhead on the wire).
const DefaultStreamChunkSize = 64 * 1024
