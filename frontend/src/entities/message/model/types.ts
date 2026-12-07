/** How a key/value string was produced from the record bytes. */
export type PayloadEncoding = 'null' | 'utf8' | 'base64' | 'avro'

export interface KafkaMessage {
  topic: string
  partition: number
  offset: number
  /** Raw key, lossless: UTF-8 text or base64 (see keyEncoding). */
  key: string
  /** Display form of the key: Avro JSON, hex for binary keys, or empty. */
  decodedKey: string
  /** "null" (no key), "utf8" or "base64". Absent on messages from older sources. */
  keyEncoding?: PayloadEncoding
  value: string
  /** "null" (tombstone), "utf8", "base64" or "avro". Absent on messages from older sources. */
  valueEncoding?: PayloadEncoding
  /** Set when the value looked like Schema Registry wire format but could not be decoded; value then holds the original bytes. */
  decodeError?: string
  timestamp: string // ISO 8601
  headers: Array<{ key: string; value: string }>
}
