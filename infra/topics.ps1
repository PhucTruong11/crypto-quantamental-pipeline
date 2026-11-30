$ErrorActionPreference = 'Stop'
$broker = @('compose','--profile','streaming','exec','-T','redpanda','rpk','topic')
$names = & docker @broker list --format json
if ($LASTEXITCODE -ne 0) { throw 'Redpanda unavailable' }
$existing = @($names | ConvertFrom-Json | ForEach-Object { $_.name })
$topics = @(
    @{ Name='raw.kline_5m'; Partitions=3; Retention='259200000'; Extra=@('-c','retention.bytes=268435456') },
    @{ Name='dlq.kline_5m'; Partitions=1; Retention='1209600000'; Extra=@() }
)
foreach ($topic in $topics) {
    if ($topic.Name -notin $existing) {
        $extra = $topic.Extra
        & docker @broker create $topic.Name -p $topic.Partitions -r 1 -c "retention.ms=$($topic.Retention)" -c compression.type=lz4 @extra
        if ($LASTEXITCODE -ne 0) { throw "Creation failed for $($topic.Name)" }
    }
    & docker @broker describe $topic.Name -s -c
    if ($LASTEXITCODE -ne 0) { throw "Cannot inspect $($topic.Name)" }
}
