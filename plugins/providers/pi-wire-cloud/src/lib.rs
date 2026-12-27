#![forbid(unsafe_code)]

//! Cloud-native LLM wire adapters: Google Gemini / Vertex AI and AWS Bedrock Converse EventStream.

#[cfg(feature = "aws-bedrock")]
pub mod bedrock;
pub mod google;

#[cfg(feature = "aws-bedrock")]
pub use bedrock::{
    AMAZON_BEDROCK_PROVIDER_ID, AmazonBedrockPlugin, AmazonBedrockProvider, AwsCredentialSettings,
    BEDROCK_CONVERSE_STREAM_API, BedrockConfig, DEFAULT_BEDROCK_BASE_URL, amazon_bedrock_models,
};
pub use google::{
    GOOGLE_GENERATIVE_AI_API, GoogleCompatibleConfig, GoogleCompatibleProvider, GooglePlugin,
    google_models,
};
#[cfg(feature = "gcp-vertex")]
pub use google::{
    GOOGLE_VERTEX_API, GoogleVertexCompatibleConfig, GoogleVertexCompatibleProvider,
    GoogleVertexPlugin, google_vertex_models,
};
