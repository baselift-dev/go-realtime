package observability

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"math"
	"reflect"
	"sort"
	"time"
)

const (
	etfVersion      = 131
	etfNewFloat     = 70
	etfSmallInteger = 97
	etfInteger      = 98
	etfAtomUTF8     = 118
	etfSmallTuple   = 104
	etfNil          = 106
	etfList         = 108
	etfBinary       = 109
	etfSmallBig     = 110
)

func encodeBERT(value any) ([]byte, error) {
	var buffer bytes.Buffer
	buffer.WriteByte(etfVersion)
	if err := writeBERTTerm(&buffer, value); err != nil {
		return nil, err
	}
	return buffer.Bytes(), nil
}

func writeBERTTerm(buffer *bytes.Buffer, value any) error {
	switch typed := value.(type) {
	case nil:
		return writeAtom(buffer, "nil")
	case string:
		buffer.WriteByte(etfBinary)
		_ = binary.Write(buffer, binary.BigEndian, uint32(len(typed)))
		buffer.WriteString(typed)
		return nil
	case []byte:
		buffer.WriteByte(etfBinary)
		_ = binary.Write(buffer, binary.BigEndian, uint32(len(typed)))
		buffer.Write(typed)
		return nil
	case bool:
		return writeTuple(buffer, []any{bertAtom("bert"), bertAtom(fmt.Sprint(typed))})
	case int:
		return writeInteger(buffer, int64(typed))
	case int8:
		return writeInteger(buffer, int64(typed))
	case int16:
		return writeInteger(buffer, int64(typed))
	case int32:
		return writeInteger(buffer, int64(typed))
	case int64:
		return writeInteger(buffer, typed)
	case uint:
		return writeUnsigned(buffer, uint64(typed))
	case uint8:
		return writeUnsigned(buffer, uint64(typed))
	case uint16:
		return writeUnsigned(buffer, uint64(typed))
	case uint32:
		return writeUnsigned(buffer, uint64(typed))
	case uint64:
		return writeUnsigned(buffer, typed)
	case float32:
		return writeFloat(buffer, float64(typed))
	case float64:
		return writeFloat(buffer, typed)
	case time.Time:
		return writeBERTTerm(buffer, typed.UTC().Format(time.RFC3339Nano))
	case time.Duration:
		return writeInteger(buffer, int64(typed))
	case map[string]any:
		return writeBERTMap(buffer, typed)
	case map[string]string:
		converted := make(map[string]any, len(typed))
		for key, item := range typed {
			converted[key] = item
		}
		return writeBERTMap(buffer, converted)
	case []any:
		return writeBERTList(buffer, typed)
	case []string:
		converted := make([]any, len(typed))
		for index, item := range typed {
			converted[index] = item
		}
		return writeBERTList(buffer, converted)
	case bertAtom:
		return writeAtom(buffer, string(typed))
	}

	converted := reflect.ValueOf(value)
	if converted.IsValid() && (converted.Kind() == reflect.Slice || converted.Kind() == reflect.Array) {
		items := make([]any, converted.Len())
		for index := range items {
			items[index] = converted.Index(index).Interface()
		}
		return writeBERTList(buffer, items)
	}
	return writeBERTTerm(buffer, fmt.Sprint(value))
}

type bertAtom string

func writeAtom(buffer *bytes.Buffer, value string) error {
	if len(value) > math.MaxUint16 {
		return fmt.Errorf("BERT atom is too long")
	}
	buffer.WriteByte(etfAtomUTF8)
	_ = binary.Write(buffer, binary.BigEndian, uint16(len(value)))
	buffer.WriteString(value)
	return nil
}

func writeTuple(buffer *bytes.Buffer, values []any) error {
	if len(values) > math.MaxUint8 {
		return fmt.Errorf("BERT tuple is too large")
	}
	buffer.WriteByte(etfSmallTuple)
	buffer.WriteByte(byte(len(values)))
	for _, value := range values {
		if err := writeBERTTerm(buffer, value); err != nil {
			return err
		}
	}
	return nil
}

func writeBERTMap(buffer *bytes.Buffer, values map[string]any) error {
	keys := make([]string, 0, len(values))
	for key := range values {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	pairs := make([]any, 0, len(keys))
	for _, key := range keys {
		pairs = append(pairs, bertTuple{key, values[key]})
	}
	return writeTuple(buffer, []any{bertAtom("bert"), bertAtom("dict"), bertList(pairs)})
}

type bertTuple []any
type bertList []any

func writeBERTList(buffer *bytes.Buffer, values []any) error {
	if len(values) == 0 {
		return writeTuple(buffer, []any{bertAtom("bert"), bertAtom("nil")})
	}
	buffer.WriteByte(etfList)
	_ = binary.Write(buffer, binary.BigEndian, uint32(len(values)))
	for _, value := range values {
		switch typed := value.(type) {
		case bertTuple:
			if err := writeTuple(buffer, []any(typed)); err != nil {
				return err
			}
		default:
			if err := writeBERTTerm(buffer, value); err != nil {
				return err
			}
		}
	}
	buffer.WriteByte(etfNil)
	return nil
}

func writeInteger(buffer *bytes.Buffer, value int64) error {
	if value >= 0 && value <= math.MaxUint8 {
		buffer.WriteByte(etfSmallInteger)
		buffer.WriteByte(byte(value))
		return nil
	}
	if value >= math.MinInt32 && value <= math.MaxInt32 {
		buffer.WriteByte(etfInteger)
		_ = binary.Write(buffer, binary.BigEndian, int32(value))
		return nil
	}
	negative := value < 0
	var magnitude uint64
	if negative {
		magnitude = uint64(-(value + 1)) + 1
	} else {
		magnitude = uint64(value)
	}
	return writeBig(buffer, magnitude, negative)
}

func writeUnsigned(buffer *bytes.Buffer, value uint64) error {
	if value <= math.MaxInt64 {
		return writeInteger(buffer, int64(value))
	}
	return writeBig(buffer, value, false)
}

func writeBig(buffer *bytes.Buffer, magnitude uint64, negative bool) error {
	var digits [8]byte
	count := 0
	for magnitude > 0 {
		digits[count] = byte(magnitude)
		magnitude >>= 8
		count++
	}
	if count == 0 {
		count = 1
	}
	buffer.WriteByte(etfSmallBig)
	buffer.WriteByte(byte(count))
	if negative {
		buffer.WriteByte(1)
	} else {
		buffer.WriteByte(0)
	}
	buffer.Write(digits[:count])
	return nil
}

func writeFloat(buffer *bytes.Buffer, value float64) error {
	buffer.WriteByte(etfNewFloat)
	_ = binary.Write(buffer, binary.BigEndian, math.Float64bits(value))
	return nil
}
