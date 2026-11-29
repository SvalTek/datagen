local ctx = ...
local inputRecords = ctx.stageInput or {}
local normalized = {}
local highHintCount = 0
local missingContentCount = 0

for i = 1, #inputRecords do
  local row = inputRecords[i] or {}
  local ticketId = Object.get(row, "id", Prompt.render("ticket-$1", {}, i):await())
  local title = Text.trim(Object.get(row, "title", ""))
  local body = Text.trim(Object.get(row, "body", ""))
  local product = Text.lower(Object.get(row, "product", "general"))
  local priorityHint = Text.lower(Object.get(row, "priorityHint", "medium"))

  local metaRaw = Object.get(row, "meta.raw_json", nil)
  if metaRaw ~= nil then
    local parsedMeta = Json.decode(metaRaw, {})
    if Object.has(parsedMeta, "severity") then
      priorityHint = Text.lower(Object.get(parsedMeta, "severity", priorityHint))
    end
  end

  if priorityHint == "high" then
    highHintCount = highHintCount + 1
  end

  if title == "" or body == "" then
    missingContentCount = missingContentCount + 1
    Diagnostics.warning(
      "lua.preprocess.missing_text",
      Prompt.render("ticket {id} is missing title/body content", { id = ticketId }):await()
    )
  end

  normalized[#normalized + 1] = {
    id = tostring(ticketId),
    title = title,
    body = body,
    product = product,
    productLabel = Text.upper(product),
    priorityHint = priorityHint,
    slug = Text.slug(title)
  }
end

if #normalized == 0 then
  Diagnostics.warning("lua.preprocess.empty", "No tickets were found in pipeline input")
end

local stats = {
  inputCount = #inputRecords,
  highHintCount = 0,
  missingContentCount = 0
}
stats = Object.set(stats, "highHintCount", highHintCount)
stats = Object.set(stats, "missingContentCount", missingContentCount)

local auditJson = Json.encode({
  source = "pipeline_input",
  stage = ctx.stageIdentifier
})
local audit = Json.decode(auditJson, {})

return {
  tickets = normalized,
  stats = stats,
  audit = audit
}
