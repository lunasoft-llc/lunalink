-- LunaLink Wireshark dissector (protocol revision 2.0, docs/PROTOCOL.md).
--
-- Install: copy this file to the Wireshark personal plugin folder, or run
--   tshark -X lua_script:lunalink.lua -r capture.pcap -V
-- The default TCP port is 7788 (Edit > Preferences > Protocols > LunaLink).
--
-- Written for Wireshark 3.x/4.x (Lua 5.2 to 5.4). No external modules.

local ll = Proto("lunalink", "LunaLink Protocol")

local DEFAULT_PORT = 7788
ll.prefs.port = Pref.uint("TCP port", DEFAULT_PORT, "TCP port of the LunaLink master")
ll.prefs.nocrc_check = Pref.bool("Skip CRC check when 0x0000", true,
    "When a frame carries CRC 0x0000 (no-crc capability), do not report a CRC error")

----------------------------------------------------------------------
-- Header fields
----------------------------------------------------------------------
local MSG_NAMES = {
    [0x01] = "Hello", [0x02] = "HelloAck", [0x03] = "TagDelta", [0x04] = "TagWriteCmd",
    [0x05] = "TagWriteAck", [0x06] = "Heartbeat", [0x07] = "HeartbeatAck", [0x08] = "SnapshotReq",
    [0x09] = "SnapshotResp", [0x0A] = "Subscribe", [0x0B] = "Error", [0x0C] = "Ping",
    [0x0D] = "Pong", [0x0E] = "Ack", [0x0F] = "TagDeltaAck", [0x10] = "HistoryBatch",
    [0x11] = "HistoryBatchAck", [0x12] = "Goodbye", [0x13] = "BrowseReq", [0x14] = "BrowseResp",
    [0x15] = "EventAck",
}
local ERROR_NAMES = {
    [1] = "bad-magic", [2] = "frame-too-large", [3] = "not-authenticated", [4] = "unsupported-version",
    [5] = "decode-failed", [6] = "rate-limited", [7] = "heartbeat-timeout", [8] = "shutting-down",
    [9] = "unauthorized-tag",
}
local DATATYPE_NAMES = {
    [0] = "Bool", [1] = "Int16", [2] = "UInt16", [3] = "Int32", [4] = "UInt32", [5] = "Float32",
    [6] = "Float64", [7] = "String", [8] = "Enum", [9] = "Json", [10] = "Int64Array",
    [11] = "Float64Array", [12] = "StringArray", [13] = "Blob",
}
local QUALITY_NAMES = { [1] = "Good", [2] = "Bad", [3] = "Uncertain", [4] = "NotConnected" }
local STATUS_NAMES = { [0] = "Unknown", [1] = "Succeeded", [2] = "Failed", [3] = "Expired" }

local f = ll.fields
f.magic = ProtoField.uint32("lunalink.magic", "Magic", base.HEX)
f.version = ProtoField.uint8("lunalink.version", "Version", base.DEC)
f.msgtype = ProtoField.uint8("lunalink.type", "MessageType", base.HEX, MSG_NAMES)
f.flags = ProtoField.uint8("lunalink.flags", "Flags", base.HEX)
f.flag_comp = ProtoField.bool("lunalink.flags.compressed", "Compressed", 8, nil, 0x01)
f.flag_ack = ProtoField.bool("lunalink.flags.requires_ack", "RequiresAck", 8, nil, 0x02)
f.flag_res = ProtoField.uint8("lunalink.flags.reserved", "Reserved", base.HEX, nil, 0xFC)
f.seq = ProtoField.uint32("lunalink.seq", "Transport sequence", base.DEC)
f.plen = ProtoField.uint32("lunalink.payload_len", "PayloadLen", base.DEC)
f.crc = ProtoField.uint16("lunalink.crc", "CRC16", base.HEX)
f.crc_calc = ProtoField.uint16("lunalink.crc.calculated", "CRC16 calculated", base.HEX)
f.crc_ok = ProtoField.bool("lunalink.crc.valid", "CRC valid")
f.payload = ProtoField.bytes("lunalink.payload", "Payload")
f.msgname = ProtoField.string("lunalink.message", "Message")

local ef_crc = ProtoExpert.new("lunalink.crc.bad", "LunaLink CRC16 mismatch", expert.group.CHECKSUM, expert.severity.ERROR)
local ef_magic = ProtoExpert.new("lunalink.magic.bad", "LunaLink bad magic", expert.group.MALFORMED, expert.severity.ERROR)
local ef_ver = ProtoExpert.new("lunalink.version.bad", "LunaLink unsupported frame version", expert.group.PROTOCOL, expert.severity.WARN)
local ef_big = ProtoExpert.new("lunalink.len.bad", "LunaLink PayloadLen above 4 MiB", expert.group.MALFORMED, expert.severity.ERROR)
local ef_decomp = ProtoExpert.new("lunalink.decompress", "LunaLink compressed payload could not be decompressed", expert.group.UNDECODED, expert.severity.WARN)
local ef_decode = ProtoExpert.new("lunalink.decode", "LunaLink payload is not valid MessagePack", expert.group.MALFORMED, expert.severity.WARN)
local ef_unknown = ProtoExpert.new("lunalink.type.unknown", "LunaLink unknown MessageType (receivers ignore it)", expert.group.PROTOCOL, expert.severity.NOTE)
local ef_error = ProtoExpert.new("lunalink.error.msg", "LunaLink Error message", expert.group.RESPONSE_CODE, expert.severity.WARN)
local ef_reject = ProtoExpert.new("lunalink.reject", "LunaLink HelloAck rejected", expert.group.RESPONSE_CODE, expert.severity.WARN)
local ef_nack = ProtoExpert.new("lunalink.deltaack.nack", "LunaLink TagDeltaAck not accepted (gap or rejection)", expert.group.SEQUENCE, expert.severity.WARN)
local ef_dup = ProtoExpert.new("lunalink.deltaack.dup", "LunaLink TagDeltaAck duplicate", expert.group.SEQUENCE, expert.severity.NOTE)
local ef_resync = ProtoExpert.new("lunalink.resync", "LunaLink resync baseline", expert.group.SEQUENCE, expert.severity.NOTE)
ll.experts = { ef_crc, ef_magic, ef_ver, ef_big, ef_decomp, ef_decode, ef_unknown, ef_error,
    ef_reject, ef_nack, ef_dup, ef_resync }

local f_tcp_stream = Field.new("tcp.stream")

----------------------------------------------------------------------
-- CRC16 (CCITT-FALSE) with a table
----------------------------------------------------------------------
local CRC_TABLE = {}
do
    for i = 0, 255 do
        local c = i * 256
        for _ = 1, 8 do
            if c >= 0x8000 then
                c = ((c * 2) % 0x10000)
                -- xor 0x1021 without bit operators
                local a, b, r, bit = c, 0x1021, 0, 1
                for _ = 1, 16 do
                    if (a % 2) ~= (b % 2) then r = r + bit end
                    a = (a - a % 2) / 2; b = (b - b % 2) / 2; bit = bit * 2
                end
                c = r
            else
                c = c * 2
            end
        end
        CRC_TABLE[i] = c
    end
end

local function bxor16(a, b)
    local r, bit = 0, 1
    for _ = 1, 16 do
        if (a % 2) ~= (b % 2) then r = r + bit end
        a = (a - a % 2) / 2; b = (b - b % 2) / 2; bit = bit * 2
    end
    return r
end

local function crc16(s, from, to)
    local crc = 0xFFFF
    for i = from, to do
        local idx = bxor16(math.floor(crc / 256), s:byte(i))
        crc = bxor16(CRC_TABLE[idx], (crc % 256) * 256)
    end
    return crc
end

----------------------------------------------------------------------
-- LZ4 block decompression (pure Lua)
----------------------------------------------------------------------
local unpack_fn = table.unpack or unpack

-- Returns the decompressed string, or nil plus an error text.
local function lz4_block(src, pos, expected_len)
    local n = #src
    local out, olen = {}, 0 -- out holds single bytes (numbers) for simplicity of back-references
    local function emit_byte(b) olen = olen + 1; out[olen] = b end
    while pos <= n do
        local token = src:byte(pos); pos = pos + 1
        local lit = math.floor(token / 16)
        local mlen = token % 16
        if lit == 15 then
            repeat
                if pos > n then return nil, "truncated literal length" end
                local b = src:byte(pos); pos = pos + 1
                lit = lit + b
            until b ~= 255
        end
        if pos + lit - 1 > n then return nil, "literal run past end" end
        for i = 0, lit - 1 do emit_byte(src:byte(pos + i)) end
        pos = pos + lit
        if pos > n then break end -- last sequence has literals only
        if pos + 1 > n then return nil, "truncated offset" end
        local offset = src:byte(pos) + src:byte(pos + 1) * 256
        pos = pos + 2
        if offset == 0 or offset > olen then return nil, "bad match offset" end
        if mlen == 15 then
            repeat
                if pos > n then return nil, "truncated match length" end
                local b = src:byte(pos); pos = pos + 1
                mlen = mlen + b
            until b ~= 255
        end
        mlen = mlen + 4
        local start = olen - offset
        for i = 1, mlen do emit_byte(out[start + i]) end
        if expected_len and olen > expected_len then return nil, "output larger than announced" end
    end
    if expected_len and olen ~= expected_len then return nil, "length mismatch" end
    local parts = {}
    local CH = 4096
    for i = 1, olen, CH do
        parts[#parts + 1] = string.char(unpack_fn(out, i, math.min(i + CH - 1, olen)))
    end
    return table.concat(parts)
end

-- Portable container (section 4.2.1): ULEB128 length + raw block.
local function unwrap_portable(p)
    local len, shift, pos = 0, 1, 1
    while true do
        if pos > #p or pos > 5 then return nil, "bad varint" end
        local b = p:byte(pos); pos = pos + 1
        len = len + (b % 128) * shift
        shift = shift * 128
        if b < 128 then break end
    end
    if len < 1 or len > 4194304 then return nil, "bad length" end
    return lz4_block(p, pos, len)
end

-- K4os LZ4Pickler container (section 4.2).
local function unwrap_k4os(p)
    if #p < 1 then return nil, "empty" end
    local h = p:byte(1)
    if h % 8 ~= 0 then return nil, "container version" end
    if math.floor(h / 8) % 8 ~= 0 then return nil, "reserved bits" end
    local w = math.floor(h / 64)
    local width = ({ [0] = 0, 1, 2, 4 })[w]
    local diff = 0
    if #p < 1 + width then return nil, "truncated" end
    for i = width, 1, -1 do diff = diff * 256 + p:byte(1 + i) end
    local data_pos = 2 + width
    if diff == 0 then return p:sub(data_pos) end
    local data_len = #p - data_pos + 1
    return lz4_block(p, data_pos, data_len + diff)
end

----------------------------------------------------------------------
-- MessagePack decoder (arrays only needed, maps tolerated)
----------------------------------------------------------------------
local NIL = setmetatable({}, { __tostring = function() return "nil" end })
local BIN = {} -- marker metatable for bin values
local BINMT = { __index = BIN }

local function be(s, pos, n)
    local v = 0
    for i = 0, n - 1 do v = v * 256 + s:byte(pos + i) end
    return v
end

local function to_signed(v, bits)
    local half = 2 ^ (bits - 1)
    if bits >= 64 then
        -- v may already be an integer wrapped by Lua 5.3+, or a float
        if math.type and math.type(v) == "integer" then
            return v -- integer arithmetic wrapped to two's complement already
        end
        if v >= 2 ^ 63 then return v - 2 ^ 64 end
        return v
    end
    if v >= half then return v - 2 * half end
    return v
end

local function unpack_float(s, pos, n)
    -- manual IEEE 754 decode so that it works on any Lua version
    local b1 = s:byte(pos)
    local sign = (b1 >= 128) and -1 or 1
    local exp, mant, ebits, mbits, bias
    if n == 4 then
        local b2, b3, b4 = s:byte(pos + 1, pos + 3)
        exp = (b1 % 128) * 2 + math.floor(b2 / 128)
        mant = (b2 % 128) * 65536 + b3 * 256 + b4
        mbits, bias, ebits = 23, 127, 255
    else
        local b2, b3, b4, b5, b6, b7, b8 = s:byte(pos + 1, pos + 7)
        exp = (b1 % 128) * 16 + math.floor(b2 / 16)
        mant = (((((((b2 % 16) * 256 + b3) * 256 + b4) * 256 + b5) * 256 + b6) * 256 + b7) * 256) + b8
        mbits, bias, ebits = 52, 1023, 2047
    end
    if exp == ebits then
        if mant == 0 then return sign * math.huge end
        return 0 / 0
    end
    if exp == 0 then return sign * mant * 2 ^ (1 - bias - mbits) end
    return sign * (1 + mant / 2 ^ mbits) * 2 ^ (exp - bias)
end

local decode -- forward

local function decode_array(s, pos, count, depth)
    local t = { n = count }
    for i = 1, count do
        local v
        v, pos = decode(s, pos, depth + 1)
        t[i] = v
    end
    return t, pos
end

decode = function(s, pos, depth)
    depth = depth or 0
    if depth > 32 then error("nesting too deep") end
    if pos > #s then error("truncated") end
    local b = s:byte(pos); pos = pos + 1
    if b <= 0x7f then return b, pos end
    if b >= 0xe0 then return b - 256, pos end
    if b >= 0xa0 and b <= 0xbf then
        local n = b - 0xa0
        if pos + n - 1 > #s then error("truncated") end
        return s:sub(pos, pos + n - 1), pos + n
    end
    if b >= 0x90 and b <= 0x9f then return decode_array(s, pos, b - 0x90, depth) end
    if b >= 0x80 and b <= 0x8f then
        -- maps are forbidden by the spec, skip them but keep the stream aligned
        local n = (b - 0x80) * 2
        local _, np = decode_array(s, pos, n, depth)
        return { map = true }, np
    end
    if b == 0xc0 then return NIL, pos end
    if b == 0xc2 then return false, pos end
    if b == 0xc3 then return true, pos end
    local function need(n) if pos + n - 1 > #s then error("truncated") end end
    if b == 0xc4 or b == 0xc5 or b == 0xc6 then
        local lw = ({ [0xc4] = 1, [0xc5] = 2, [0xc6] = 4 })[b]
        need(lw); local n = be(s, pos, lw); pos = pos + lw
        need(n)
        return setmetatable({ raw = s:sub(pos, pos + n - 1) }, BINMT), pos + n
    end
    if b == 0xca then need(4); return unpack_float(s, pos, 4), pos + 4 end
    if b == 0xcb then need(8); return unpack_float(s, pos, 8), pos + 8 end
    if b >= 0xcc and b <= 0xcf then
        local n = 2 ^ (b - 0xcc)
        need(n); return be(s, pos, n), pos + n
    end
    if b >= 0xd0 and b <= 0xd3 then
        local n = 2 ^ (b - 0xd0)
        need(n); return to_signed(be(s, pos, n), n * 8), pos + n
    end
    if b == 0xd9 or b == 0xda or b == 0xdb then
        local lw = ({ [0xd9] = 1, [0xda] = 2, [0xdb] = 4 })[b]
        need(lw); local n = be(s, pos, lw); pos = pos + lw
        need(n); return s:sub(pos, pos + n - 1), pos + n
    end
    if b == 0xdc or b == 0xdd then
        local lw = (b == 0xdc) and 2 or 4
        need(lw); local n = be(s, pos, lw); pos = pos + lw
        if n > 1000000 then error("array too large") end
        return decode_array(s, pos, n, depth)
    end
    error(string.format("unsupported msgpack byte 0x%02x", b))
end

local function is_bin(v) return type(v) == "table" and getmetatable(v) == BINMT end

----------------------------------------------------------------------
-- Value helpers
----------------------------------------------------------------------
local function hex(s, sep)
    local t = {}
    for i = 1, #s do t[i] = string.format("%02x", s:byte(i)) end
    return table.concat(t, sep or "")
end

-- .NET Guid.ToByteArray() order to text (section 5.2)
local function guid_text(raw)
    if #raw ~= 16 then return "<" .. #raw .. " bytes: " .. hex(raw) .. ">" end
    local b = { raw:byte(1, 16) }
    local function h(...)
        local t = {}
        for _, i in ipairs({ ... }) do t[#t + 1] = string.format("%02x", b[i]) end
        return table.concat(t)
    end
    return h(4, 3, 2, 1) .. "-" .. h(6, 5) .. "-" .. h(8, 7) .. "-" .. h(9, 10) .. "-" .. h(11, 12, 13, 14, 15, 16)
end

local function fmt_ts(ms)
    if type(ms) ~= "number" then return tostring(ms) end
    if ms == 0 then return "0" end
    local secs = math.floor(ms / 1000)
    local frac = ms - secs * 1000
    local ok, txt = pcall(os.date, "!%Y-%m-%d %H:%M:%S", secs)
    if not ok or not txt then return string.format("%d ms", ms) end
    return string.format("%d (%s.%03d UTC)", ms, txt, frac)
end

local function num_text(v)
    if type(v) ~= "number" then return tostring(v) end
    if v == math.floor(v) and math.abs(v) < 2 ^ 63 then return string.format("%d", v) end
    return string.format("%.9g", v)
end

local quote
quote = function(s)
    if #s > 200 then return quote(s:sub(1, 200)) .. string.format("... (%d bytes)", #s) end
    return '"' .. s:gsub("[%c\128-\255]", function(c)
        -- keep valid UTF-8 readable: only escape control characters
        if c:byte() < 32 then return string.format("\\x%02x", c:byte()) end
        return c
    end) .. '"'
end

local function to_signed_n(raw, n)
    local v = be(raw, 1, n)
    return to_signed(v, n * 8)
end

-- Decode ValueBytes according to the DataType (section 5.3)
local function value_text(raw, dt)
    if #raw == 0 then return "null" end
    if dt == 0 then return (raw:byte(1) ~= 0) and "true" or "false" end
    if dt == 1 and #raw == 2 then return num_text(to_signed_n(raw, 2)) end
    if dt == 2 and #raw == 2 then return num_text(be(raw, 1, 2)) end
    if dt == 3 and #raw == 4 then return num_text(to_signed_n(raw, 4)) end
    if dt == 4 and #raw == 4 then return num_text(be(raw, 1, 4)) end
    if dt == 5 and #raw == 4 then return string.format("%.9g", unpack_float(raw, 1, 4)) end
    if dt == 6 and #raw == 8 then return string.format("%.17g", unpack_float(raw, 1, 8)) end
    if dt == 7 or dt == 8 or dt == 9 then return quote(raw) end
    if dt == 10 or dt == 11 or dt == 12 then
        local ok, v = pcall(decode, raw, 1, 0)
        if ok and type(v) == "table" then
            local parts = {}
            for i = 1, math.min(v.n or #v, 16) do
                local e = v[i]
                parts[#parts + 1] = (type(e) == "string") and quote(e) or num_text(e)
            end
            local more = ((v.n or #v) > 16) and (", ... (" .. (v.n or #v) .. " items)") or ""
            return "[" .. table.concat(parts, ", ") .. more .. "]"
        end
        return "<undecodable array: " .. hex(raw) .. ">"
    end
    if dt == 13 then
        local shown = #raw > 32 and (hex(raw:sub(1, 32)) .. "...") or hex(raw)
        return string.format("<blob %d bytes: %s>", #raw, shown)
    end
    return "<" .. #raw .. " bytes: " .. (#raw > 32 and hex(raw:sub(1, 32)) .. "..." or hex(raw)) .. ">"
end

----------------------------------------------------------------------
-- Schemas (section 7). Each field: { name, kind [, extra] }
-- kinds: s i b ts f bin guid guid_opt str_opt dtype quality enum:<table>
--        arr_s arr_u8 arr_guid items(<schema>) valuebytes(<dtype key index>)
----------------------------------------------------------------------
local S = {}

S.TagDeltaItem = {
    { "TagId", "guid" }, { "ValueBytes", "valuebytes", 5 }, { "Quality", "quality" },
    { "TimestampMs", "ts" }, { "DataType", "dtype" }, { "TagName", "str" },
}
S.EventItem = {
    { "EventId", "guid" }, { "SourceTagId", "guid" }, { "Severity", "i" }, { "Message", "str" },
    { "TimestampMs", "ts" }, { "Category", "str" }, { "RequiresAck", "b" }, { "Active", "b" },
}
S.DeviceInventory = {
    { "Id", "str" }, { "Name", "str" }, { "DriverId", "str" }, { "IsEnabled", "b" },
    { "HealthStatus", "str" }, { "LastSeenAtMs", "ts" },
}
S.TagInventory = {
    { "Id", "str" }, { "Name", "str" }, { "Description", "str" }, { "Unit", "str" },
    { "CurrentValue", "str" }, { "Quality", "quality" }, { "DataType", "str" }, { "TimestampMs", "ts" },
    { "Path", "str" }, { "RangeLow", "f" }, { "RangeHigh", "f" }, { "Writable", "b" }, { "Deadband", "f" },
}

local MSG = {}
MSG[0x01] = { { "NodeId", "str" }, { "NodeName", "str" }, { "Version", "str" },
    { "Capabilities", "arr_s" }, { "TimestampMs", "ts" }, { "AuthToken", "secret" } }
MSG[0x02] = { { "AssignedNodeId", "str" }, { "ServerTimeMs", "ts" }, { "HeartbeatIntervalSeconds", "i" },
    { "Accepted", "b" }, { "RejectReason", "str" }, { "Capabilities", "arr_s" },
    { "SupportedVersions", "arr_u8" } }
MSG[0x03] = { { "Deltas", "items", "TagDeltaItem" }, { "BatchTimestampMs", "ts" }, { "NodeSequence", "i" },
    { "IsResyncBaseline", "b" }, { "Events", "items", "EventItem" } }
MSG[0x04] = { { "SeqRef", "i" }, { "TagId", "guid" }, { "ValueBytes", "valuebytes", 4 }, { "DataType", "dtype" },
    { "TagName", "str" }, { "CommandId", "str" }, { "ExpiresAtMs", "ts" }, { "QueryOnly", "b" } }
MSG[0x05] = { { "SeqRef", "i" }, { "Success", "b" }, { "ErrorMessage", "str" }, { "CommandId", "str" },
    { "Status", "enum", STATUS_NAMES } }
MSG[0x06] = { { "TimestampMs", "ts" }, { "ConnectedDeviceCount", "i" }, { "CpuPercent", "f" },
    { "AvailableMemoryBytes", "i" }, { "PendingOutboxBatches", "i" }, { "PendingOutboxTagValues", "i" },
    { "PendingOutboxBytes", "i" }, { "OldestOutboxAgeSeconds", "f" }, { "LastSuccessfulSyncMs", "ts" },
    { "ConnectedAtMs", "ts" }, { "ReconnectCount", "i" }, { "Devices", "items", "DeviceInventory" },
    { "Tags", "items", "TagInventory" }, { "HistorySyncMode", "str" }, { "HistorySyncActive", "b" },
    { "HistorySyncedSamples", "i" }, { "HistoryRemainingSamples", "i" }, { "HistoryTotalSamples", "i" },
    { "HistorySyncPercent", "f" }, { "HistorySyncError", "str" } }
MSG[0x07] = { { "ServerTimeMs", "ts" } }
MSG[0x08] = { { "TagIds", "arr_guid" } }
MSG[0x09] = { { "Tags", "items", "TagDeltaItem" }, { "ServerTimeMs", "ts" } }
MSG[0x0A] = { { "TagIds", "arr_guid" } }
MSG[0x0B] = { { "Code", "enum", ERROR_NAMES }, { "Message", "str" } }
MSG[0x0C] = { { "TimestampMs", "ts" } }
MSG[0x0D] = { { "EchoTimestampMs", "ts" }, { "ServerTimestampMs", "ts" } }
MSG[0x0E] = { { "AckedSeq", "i" } }
MSG[0x0F] = { { "NodeSequence", "i" }, { "Accepted", "b" }, { "ExpectedSequence", "i" },
    { "Duplicate", "b" }, { "Error", "str" } }
MSG[0x10] = { { "BatchId", "str" }, { "Samples", "items", "TagDeltaItem" }, { "CursorTimestampMs", "ts" },
    { "CursorTagId", "guid" }, { "HasMore", "b" } }
MSG[0x11] = { { "BatchId", "str" }, { "Accepted", "b" }, { "Error", "str" } }
MSG[0x12] = { { "Reason", "str" } }
MSG[0x13] = { { "RequestId", "str" }, { "Offset", "i" }, { "MaxItems", "i" }, { "PathPrefix", "str" } }
MSG[0x14] = { { "RequestId", "str" }, { "Tags", "items", "TagInventory" }, { "HasMore", "b" },
    { "NextOffset", "i" }, { "Error", "str" } }
MSG[0x15] = { { "EventId", "guid" }, { "AckedBy", "str" }, { "AckedAtMs", "ts" }, { "Comment", "str" } }

-- Render one field value to text. `arr` is the decoded array the field lives in.
local function render(kind, v, extra, arr)
    if v == NIL then return "nil" end
    if kind == "str" or kind == "secret" then
        if type(v) ~= "string" then return "<unexpected " .. type(v) .. ">" end
        if kind == "secret" then return quote(v) .. " (" .. #v .. " chars)" end
        return quote(v)
    elseif kind == "i" then
        return num_text(v)
    elseif kind == "f" then
        if type(v) == "number" then return string.format("%.9g", v) end
        return tostring(v)
    elseif kind == "b" then
        return tostring(v)
    elseif kind == "ts" then
        return fmt_ts(v)
    elseif kind == "guid" then
        if is_bin(v) then
            if #v.raw == 0 then return "(empty)" end
            return guid_text(v.raw)
        end
        return "<unexpected " .. type(v) .. ">"
    elseif kind == "dtype" then
        return string.format("%s (%s)", num_text(v), DATATYPE_NAMES[v] or "unknown")
    elseif kind == "quality" then
        return string.format("%s (%s)", num_text(v), QUALITY_NAMES[v] or "unknown")
    elseif kind == "enum" then
        return string.format("%s (%s)", num_text(v), extra[v] or "unknown")
    elseif kind == "valuebytes" then
        if not is_bin(v) then return "<unexpected " .. type(v) .. ">" end
        local dt = arr[extra]
        if type(dt) ~= "number" then dt = 0 end
        return value_text(v.raw, dt)
    elseif kind == "arr_s" then
        if type(v) ~= "table" or v.map then return "<unexpected>" end
        local t = {}
        for i = 1, v.n do t[i] = (type(v[i]) == "string") and quote(v[i]) or tostring(v[i]) end
        return "[" .. table.concat(t, ", ") .. "]"
    elseif kind == "arr_u8" then
        if type(v) ~= "table" then return "<unexpected>" end
        local t = {}
        for i = 1, v.n do t[i] = num_text(v[i]) end
        return "[" .. table.concat(t, ", ") .. "]"
    elseif kind == "arr_guid" then
        if type(v) ~= "table" then return "<unexpected>" end
        return v.n .. " tag(s)"
    elseif kind == "items" then
        if type(v) ~= "table" then return "<unexpected>" end
        return v.n .. " item(s)"
    end
    return tostring(v)
end

local add_struct

-- Add the fields of a decoded array under `tree` according to `schema`.
add_struct = function(tree, proto, rng, arr, schema, notes)
    for i, fd in ipairs(schema) do
        local name, kind, extra = fd[1], fd[2], fd[3]
        local v = arr[i]
        if i > arr.n then
            -- missing trailing element: default value, show only for key fields
        else
            if kind == "items" and type(v) == "table" and v ~= NIL then
                local sub = tree:add(proto, rng, string.format("%s: %d item(s)", name, v.n))
                local sch = S[extra]
                for k = 1, v.n do
                    local it = v[k]
                    if type(it) == "table" and it ~= NIL then
                        local label = extra .. " #" .. (k - 1)
                        if extra == "TagDeltaItem" then
                            local nm = (it[6] ~= nil and type(it[6]) == "string") and (" " .. it[6]) or ""
                            local dt = type(it[5]) == "number" and it[5] or 0
                            local val = is_bin(it[2]) and value_text(it[2].raw, dt) or "?"
                            label = string.format("%s%s = %s", label, nm, val)
                        elseif extra == "EventItem" then
                            label = string.format("%s: %s", label, type(it[4]) == "string" and quote(it[4]) or "")
                        elseif extra == "TagInventory" or extra == "DeviceInventory" then
                            label = string.format("%s: %s", label, type(it[2]) == "string" and quote(it[2]) or "")
                        end
                        local it_tree = sub:add(proto, rng, label)
                        add_struct(it_tree, proto, rng, it, sch, notes)
                    end
                end
            elseif kind == "arr_guid" and type(v) == "table" and v ~= NIL then
                local sub = tree:add(proto, rng, string.format("%s: %d tag(s)", name, v.n))
                for k = 1, v.n do
                    if is_bin(v[k]) then sub:add(proto, rng, guid_text(v[k].raw)) end
                end
            else
                tree:add(proto, rng, name .. ": " .. render(kind, v, extra, arr))
            end
        end
    end
    if arr.n > #schema then
        tree:add(proto, rng, string.format("(%d additional field(s) from a newer revision ignored)", arr.n - #schema))
    end
end

----------------------------------------------------------------------
-- Per-conversation negotiation state (keyed by tcp.stream)
----------------------------------------------------------------------
local streams = {}
local function stream_state()
    local fld = f_tcp_stream()
    local id = fld and fld.value or -1
    local st = streams[id]
    if not st then st = {}; streams[id] = st end
    return st
end

local function has_cap(list, token)
    if type(list) ~= "table" then return false end
    for i = 1, list.n do
        if type(list[i]) == "string" and list[i]:lower() == token then return true end
    end
    return false
end

local function note_negotiation(st, mt, arr)
    if mt == 0x01 then
        st.node_lz4 = has_cap(arr[4], "lz4-block")
        st.node_nocrc = has_cap(arr[4], "no-crc")
    elseif mt == 0x02 and arr[4] == true then
        st.master_lz4 = has_cap(arr[6], "lz4-block")
        st.master_nocrc = has_cap(arr[6], "no-crc")
        st.negotiated = true
    end
end

----------------------------------------------------------------------
-- Frame dissection
----------------------------------------------------------------------
local HEADER_LEN = 15

local function get_pdu_len(tvb, pinfo, offset)
    if tvb:len() - offset < HEADER_LEN then return 0 end
    if tvb(offset, 4):uint() ~= 0x4C4C4E4B then
        -- cannot resynchronise, consume everything that is left
        return tvb:len() - offset
    end
    local plen = tvb(offset + 11, 4):uint()
    if plen > 4194304 then return tvb:len() - offset end
    return HEADER_LEN + plen + 2
end

local function looks_like_msgpack_array(s)
    if #s == 0 then return false end
    local b = s:byte(1)
    return (b >= 0x90 and b <= 0x9f) or b == 0xdc or b == 0xdd
end

local function try_decompress(st, raw)
    local order
    if st.negotiated and st.node_lz4 and st.master_lz4 then
        order = { { "lz4-block", unwrap_portable }, { "K4os LZ4Pickler", unwrap_k4os } }
    else
        order = { { "K4os LZ4Pickler", unwrap_k4os }, { "lz4-block", unwrap_portable } }
    end
    local errs = {}
    for _, o in ipairs(order) do
        local ok, out, err = pcall(o[2], raw)
        if ok and out and looks_like_msgpack_array(out) then return out, o[1] end
        errs[#errs + 1] = o[1] .. ": " .. tostring(ok and err or out)
    end
    return nil, table.concat(errs, "; ")
end

local function dissect_pdu(tvb, pinfo, tree)
    local len = tvb:len()
    pinfo.cols.protocol = "LunaLink"
    local to_master = (pinfo.dst_port == ll.prefs.port)
    local dir = to_master and "N>M" or "M>N"

    local top = tree:add(ll, tvb(), "LunaLink Protocol")
    if len < HEADER_LEN then
        top:add_proto_expert_info(ef_magic, "Frame shorter than the 15 byte header")
        return len
    end

    local magic = tvb(0, 4):uint()
    local mti = top:add(f.magic, tvb(0, 4))
    if magic ~= 0x4C4C4E4B then
        mti:add_proto_expert_info(ef_magic)
        pinfo.cols.info = "LunaLink bad magic, stream cannot be resynchronised"
        return len
    end
    local version = tvb(4, 1):uint()
    local vi = top:add(f.version, tvb(4, 1))
    if version ~= 1 then vi:add_proto_expert_info(ef_ver) end
    local mt = tvb(5, 1):uint()
    local mname = MSG_NAMES[mt] or string.format("Unknown(0x%02X)", mt)
    local mti2 = top:add(f.msgtype, tvb(5, 1))
    if not MSG_NAMES[mt] then mti2:add_proto_expert_info(ef_unknown) end
    local flags = tvb(6, 1):uint()
    local ft = top:add(f.flags, tvb(6, 1))
    ft:add(f.flag_comp, tvb(6, 1))
    ft:add(f.flag_ack, tvb(6, 1))
    ft:add(f.flag_res, tvb(6, 1))
    local compressed = (flags % 2) == 1
    local seq = tvb(7, 4):uint()
    top:add(f.seq, tvb(7, 4))
    local plen = tvb(11, 4):uint()
    local pli = top:add(f.plen, tvb(11, 4))
    if plen > 4194304 then
        pli:add_proto_expert_info(ef_big)
        pinfo.cols.info = "LunaLink PayloadLen too large"
        return len
    end

    local st = stream_state()
    local have_payload = len >= HEADER_LEN + plen
    local payload_rng = (plen > 0 and have_payload) and tvb(HEADER_LEN, plen) or nil
    if plen > 0 and have_payload then top:add(f.payload, payload_rng) end

    -- CRC
    local crc_ok = nil
    if len >= HEADER_LEN + plen + 2 then
        local crc_rng = tvb(HEADER_LEN + plen, 2)
        local wire = crc_rng:uint()
        local ci = top:add(f.crc, crc_rng)
        local calc = crc16(tvb:raw(0, HEADER_LEN + plen), 1, HEADER_LEN + plen)
        if wire == 0 and ll.prefs.nocrc_check and mt ~= 0x01 and mt ~= 0x02 then
            ci:append_text(" (0x0000: no-crc, not validated)")
        elseif wire == calc then
            crc_ok = true
            ci:append_text(" [correct]")
            ci:add(f.crc_ok, tvb(HEADER_LEN + plen, 2), true):set_generated()
        else
            crc_ok = false
            ci:append_text(string.format(" [INCORRECT, should be 0x%04x]", calc))
            ci:add(f.crc_calc, calc):set_generated()
            ci:add_proto_expert_info(ef_crc, string.format("CRC16 mismatch: wire 0x%04x, calculated 0x%04x", wire, calc))
        end
    end

    local info = string.format("%s %s seq=%d", dir, mname, seq)
    if not have_payload then
        top:add_proto_expert_info(ef_decode, "Payload truncated in capture")
        pinfo.cols.info = info .. " [truncated]"
        return len
    end

    -- Payload
    local raw = plen > 0 and tvb:raw(HEADER_LEN, plen) or ""
    local used_raw = raw
    local ptree = top:add(ll, payload_rng or tvb(HEADER_LEN, 0), mname .. " payload")
    if compressed then
        local out, how = try_decompress(st, raw)
        if out then
            ptree:append_text(string.format(" (compressed, %s, %d -> %d bytes)", how, plen, #out))
            used_raw = out
            local dtvb = ByteArray.new(hex(out)):tvb("Decompressed " .. mname)
            -- Shown as a separate data source tab in Wireshark
            ptree:add(ll, dtvb(), "Decompressed payload: " .. #out .. " bytes")
        else
            ptree:append_text(" (compressed, could not decompress)")
            ptree:add_proto_expert_info(ef_decomp, "Compressed payload not decodable: " .. tostring(how))
            pinfo.cols.info = info .. " [compressed, undecoded]"
            return len
        end
    end

    local ok, arr = pcall(decode, used_raw, 1, 0)
    if not ok or type(arr) ~= "table" or arr == NIL then
        ptree:add_proto_expert_info(ef_decode, "MessagePack decode failed: " .. tostring(arr))
        pinfo.cols.info = info .. " [undecodable]"
        return len
    end

    local schema = MSG[mt]
    if schema then
        local rng = payload_rng or tvb(HEADER_LEN, 0)
        add_struct(ptree, ll, rng, arr, schema)
        if not pinfo.visited then note_negotiation(st, mt, arr) end

        -- summaries and expert info
        if mt == 0x01 then
            info = info .. string.format(" node=%s", render("str", arr[1] or NIL))
        elseif mt == 0x02 then
            if arr[4] == true then
                info = info .. " accepted"
            else
                info = info .. " REJECTED " .. render("str", arr[5] or NIL)
                ptree:add_proto_expert_info(ef_reject, "HelloAck rejected: " .. tostring(arr[5]))
            end
        elseif mt == 0x03 then
            local nd = (type(arr[1]) == "table" and arr[1].n) or 0
            local ne = (type(arr[5]) == "table" and arr[5] ~= NIL and arr[5].n) or 0
            info = info .. string.format(" NodeSequence=%s values=%d", num_text(arr[3] or 0), nd)
            if ne > 0 then info = info .. " events=" .. ne end
            if arr[4] == true then
                info = info .. " RESYNC"
                ptree:add_proto_expert_info(ef_resync)
            end
        elseif mt == 0x0F then
            info = info .. string.format(" NodeSequence=%s Accepted=%s Expected=%s",
                num_text(arr[1] or 0), tostring(arr[2]), num_text(arr[3] or 0))
            if arr[4] == true then
                info = info .. " DUP"
                ptree:add_proto_expert_info(ef_dup)
            end
            if arr[2] ~= true then ptree:add_proto_expert_info(ef_nack) end
        elseif mt == 0x0B then
            local code = arr[1]
            info = info .. string.format(" %s: %s", ERROR_NAMES[code] or tostring(code),
                type(arr[2]) == "string" and arr[2]:sub(1, 80) or "")
            ptree:add_proto_expert_info(ef_error, string.format("Error %s (%s)", tostring(code), ERROR_NAMES[code] or "unknown"))
        elseif mt == 0x12 then
            info = info .. " " .. (type(arr[1]) == "string" and arr[1]:sub(1, 80) or "")
        elseif mt == 0x04 then
            info = info .. " cmd=" .. (type(arr[6]) == "string" and arr[6] or "?")
        elseif mt == 0x05 then
            info = info .. " status=" .. (STATUS_NAMES[arr[5]] or tostring(arr[5]))
        end
    end
    if compressed then info = info .. " [lz4]" end
    if crc_ok == false then info = info .. " [BAD CRC]" end
    pinfo.cols.info = info
    top:append_text(", " .. mname)
    return len
end

function ll.dissector(tvb, pinfo, tree)
    dissect_tcp_pdus(tvb, tree, HEADER_LEN, get_pdu_len, function(t, p, tr)
        dissect_pdu(t, p, tr)
    end, true)
    return tvb:len()
end

local tcp_port = DissectorTable.get("tcp.port")
local current_port = DEFAULT_PORT
tcp_port:add(current_port, ll)

function ll.prefs_changed()
    if current_port ~= ll.prefs.port then
        tcp_port:remove(current_port, ll)
        current_port = ll.prefs.port
        tcp_port:add(current_port, ll)
    end
end
