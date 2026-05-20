local ctx = ...
local turn = Datagen.clone(ctx.turn)
local text = Datagen.get(turn, "value", "")

text = string.gsub(text, "\r\n", "\n")
text = string.gsub(text, "\r", "\n")

local open_tag = "<think>"
local close_tag = "</think>"

local start_pos = text:find(open_tag, 1, true)
if not start_pos then
  turn.value = text
  return turn
end

local end_pos = text:find(close_tag, start_pos, true)
if not end_pos then
  turn.value = text
  return turn
end

local function matching_closer(open_char)
  if open_char == "(" then return ")" end
  if open_char == "[" then return "]" end
  if open_char == "{" then return "}" end
  return open_char
end

local function expected_closers_for(openers)
  local out = {}
  for i = #openers, 1, -1 do
    local open_char = openers:sub(i, i)
    table.insert(out, matching_closer(open_char))
  end
  return table.concat(out)
end

local function has_substantive_content(s)
  return s:find("[%w]") ~= nil
end

local function is_closer_char(ch)
  return ch == "*" or ch == "_" or ch == "~" or ch == "`" or
    ch == ")" or ch == "]" or ch == "}"
end

local function consume_leading_closers(s)
  local i = 1
  while i <= #s do
    local ch = s:sub(i, i)
    if not is_closer_char(ch) then
      break
    end
    i = i + 1
  end

  if i == 1 then
    return nil, s
  end

  return s:sub(1, i - 1), s:sub(i)
end

local close_end = end_pos + #close_tag - 1
local before = text:sub(1, start_pos - 1)
local think_block = text:sub(start_pos, close_end)
local after = text:sub(close_end + 1)

before = before:gsub("%s+$", "")

local leading_closer, after_rest = consume_leading_closers(after)
if leading_closer then
  local line_before = before:match("([^\n]*)$") or ""
  local line_before_start = #before - #line_before + 1
  local before_head = before:sub(1, line_before_start - 1)

  if has_substantive_content(line_before) then
    before = before .. leading_closer
    after = after_rest
  else
    local openers_only = line_before:match("^([%*_%~`%(%[%{]+)$")
    if openers_only and expected_closers_for(openers_only) == leading_closer then
      before = before_head:gsub("%s+$", "")
      after = after_rest
    end
  end
end

after = after:gsub("^%s+", "")

local parts = {}
if before ~= "" then
  table.insert(parts, before)
end
table.insert(parts, think_block)
if after ~= "" then
  table.insert(parts, after)
end

local new_text = table.concat(parts, "\n")
turn.value = new_text

Datagen.emitInfo(
  "lua.fixed_inline_think",
  string.format("Original: %s\nRewritten: %s", text, new_text)
)

return turn
