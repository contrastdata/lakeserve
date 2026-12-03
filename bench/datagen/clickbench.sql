-- ClickBench `hits` as the well-kept Iceberg copy. Variables: db, src (hits.parquet).
-- The source file stores strings as untyped binary, times as Unix seconds and dates as days
-- since the epoch. They become STRING, TIMESTAMP and DATE, the types Snowflake's and
-- ClickHouse's ClickBench tables use, so every engine runs the same queries. The table is then
-- rewritten in full, z-ordered on its leading ClickHouse sort keys, at about 256 MB per file, and
-- given those keys as its sort order, which rewrite.py writes Lakeserve's copy in.
CREATE NAMESPACE IF NOT EXISTS bench.${db};
DROP TABLE IF EXISTS bench.${db}.hits PURGE;

CREATE TABLE bench.${db}.hits USING iceberg TBLPROPERTIES (${props})
AS SELECT
  WatchID, JavaEnable, Title, GoodEvent,
  CAST(timestamp_seconds(EventTime) AS TIMESTAMP) AS EventTime,
  date_add(DATE '1970-01-01', CAST(EventDate AS INT)) AS EventDate,
  CounterID, ClientIP, RegionID, UserID, CounterClass, OS, UserAgent, URL, Referer, IsRefresh,
  RefererCategoryID, RefererRegionID, URLCategoryID, URLRegionID, ResolutionWidth,
  ResolutionHeight, ResolutionDepth, FlashMajor, FlashMinor, FlashMinor2, NetMajor, NetMinor,
  UserAgentMajor, UserAgentMinor, CookieEnable, JavascriptEnable, IsMobile, MobilePhone,
  MobilePhoneModel, Params, IPNetworkID, TraficSourceID, SearchEngineID, SearchPhrase,
  AdvEngineID, IsArtifical, WindowClientWidth, WindowClientHeight, ClientTimeZone,
  CAST(timestamp_seconds(ClientEventTime) AS TIMESTAMP) AS ClientEventTime,
  SilverlightVersion1, SilverlightVersion2, SilverlightVersion3, SilverlightVersion4,
  PageCharset, CodeVersion, IsLink, IsDownload, IsNotBounce, FUniqID, OriginalURL, HID,
  IsOldCounter, IsEvent, IsParameter, DontCountHits, WithHash, HitColor,
  CAST(timestamp_seconds(LocalEventTime) AS TIMESTAMP) AS LocalEventTime,
  Age, Sex, Income, Interests, Robotness, RemoteIP, WindowName, OpenerName, HistoryLength,
  BrowserLanguage, BrowserCountry, SocialNetwork, SocialAction, HTTPError, SendTiming,
  DNSTiming, ConnectTiming, ResponseStartTiming, ResponseEndTiming, FetchTiming,
  SocialSourceNetworkID, SocialSourcePage, ParamPrice, ParamOrderID, ParamCurrency,
  ParamCurrencyID, OpenstatServiceName, OpenstatCampaignID, OpenstatAdID, OpenstatSourceID,
  UTMSource, UTMMedium, UTMCampaign, UTMContent, UTMTerm, FromTag, HasGCLID, RefererHash,
  URLHash, CLID
FROM parquet.`${src}`;

ALTER TABLE bench.${db}.hits WRITE ORDERED BY CounterID, EventDate;
CALL bench.system.rewrite_data_files(table => 'bench.${db}.hits', strategy => 'sort',
  sort_order => 'zorder(CounterID, EventDate)',
  options => map('rewrite-all', 'true', 'target-file-size-bytes', '268435456',
                 'max-file-group-size-bytes', '10995116277760'));
