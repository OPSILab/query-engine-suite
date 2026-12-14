const { parse } = require('graphql')

// the schema as a parsed document (what gql`` gave with Apollo Server 3)
const typeDefs = parse(/* GraphQL */ `
  

  # Source documents are schemaless (see api/models/Source.js, strict: false):
  # nothing written by the Source-Connector is guaranteed to have any given
  # field, so no field of Source (or of the Data it may contain) is non-null.
  # A non-null field that turns out null in one document makes GraphQL null
  # out that whole list element and add an error for it.
  type Data {
    datapoints: [DataPoint]
  }

  type Source {
    id: ID
    # The collection the document comes from: api (apiConnector), orion (Orion datasets), minio (MinIO files)
    collection: String
    name: String
    # Set by the Source-Connector's apiConnector (the polled API's URL and the
    # item's original id); absent on documents coming from MinIO.
    source: String
    sourceId: String
    data: Data
    # The whole document as stored, whatever its structure - the way to reach
    # fields this schema doesn't (and, the collection being schemaless, can't)
    # declare, without touching the schema or restarting when new kinds of
    # documents get inserted. \`fields\` keeps only the given top-level keys;
    # omit it to get everything (careful: documents from MinIO carry the whole
    # uploaded file, e.g. under \`json\` or \`csv\`).
    doc(fields: [String]): JSON
  }

  scalar JSON

  type DataPoint {
    _id: String
    source: String
    survey: String
    surveyName: String
    surveyData: String
    region: String
    dimensions: [String]
    aggregationPeriod: String
    value: JSON
    exclude: [String]
    timestamp: String
    smartKeys: [String]
    references: [String]
    fromUrl: String
    meta: Meta
    updateFrequency: String
  }

  type Meta {
    quality: String
  }

  type Query {
    # Source documents visible to the user (Private / Shared / Public, like the REST queries).
    #   filter: MongoDB filter as JSON - simplest as a block string, which needs no escaping:
    #             sources(filter: """{"record.bucketName": "public-data", "year": {"$gte": 2020}}""")
    #           (or a JSON object through variables). Read operators only: $eq $ne $gt $gte $lt $lte $in $nin
    #           $exists $type $regex $options $not $and $or $nor $elemMatch $all $size $mod
    #   name:   "contains", case insensitive
    #   source: exact origin url of API / Orion records
    #   collections: api, orion, minio and those of config.collections (e.g. sql) - default queryOptions.defaultCollections, ["api", "minio"] unless configured
    #                (the Orion datapoints: datapoints(...))
    #   limit:  default queryOptions.graphQLDefaultLimit (100 if not set), at most queryOptions.graphQLMaxLimit (1000 if not set);
    #           limit and skip apply to each collection
    # To read the stored data use doc (whole document) or doc(fields: [...]).
    sources(filter: JSON, name: String, source: String, collections: [String], limit: Int, skip: Int): [Source]
    # How many documents sources would return without limit / skip
    sourcesCount(filter: JSON, name: String, source: String, collections: [String]): Int
    # Surveys that have datapoints (from the dimensions collection), to use in datapoints(survey: ...).
    # limit: same default / maximum as sources.
    surveys(limit: Int): [String]
    source(id: ID!): Source
    datapoints(
      survey: String
      source: String
      region: String
      geo: String
      sex: String
      age: String
      year: String
      unit: String
      frequency: String
      dimensions: [String]
      exclude: [String]
      filterBy: Int
      filter: [String]
      sortBy: [String]
      sortOrder: [String]
      timestamp: String
      value: Float
      limit: Int
      lang: String
    ): [DataPoint!]!
  }

  type Dimension {
    geo: String
    sex: String
    unit: String
    age: String
    year: String
    frequency: String
  }

  # No Mutation type: the GraphQL API is read-only (createSource / updateSource / deleteSource were removed).
`)

module.exports = typeDefs
