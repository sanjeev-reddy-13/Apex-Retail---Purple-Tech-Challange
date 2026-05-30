param(
    [string]$InputVideo = "",
    [string]$ApiUrl = "http://localhost:8000",
    [string]$StoreId = "STORE_BLR_002",
    [string]$Output = "data/events.jsonl"
)

$argsList = @("-m", "pipeline.detect", "--store-id", $StoreId, "--output", $Output, "--api-url", $ApiUrl)
if ($InputVideo -ne "") {
    $argsList += @("--input", $InputVideo)
}
python $argsList

