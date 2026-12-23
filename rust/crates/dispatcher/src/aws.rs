use std::collections::HashMap;
use std::time::Duration;

use anyhow::Result;
use async_trait::async_trait;
use aws_config::SdkConfig;
use aws_config::timeout::TimeoutConfig;
use aws_sdk_dynamodb::types::{AttributeValue, ReturnValue};
use aws_sdk_sqs::types::{ChangeMessageVisibilityBatchRequestEntry, QueueAttributeName};

use crate::drain::{Message, Queue};
use crate::lease::{Item, Table};

const TIMEOUT: Duration = Duration::from_secs(5);
const WAIT_SECONDS: i32 = 20;
const RECEIVE_TIMEOUT: Duration = Duration::from_secs(WAIT_SECONDS as u64 + 5);
const BATCH: i32 = 10;

fn bounded(timeout: Duration) -> TimeoutConfig {
    TimeoutConfig::builder().operation_timeout(timeout).build()
}

pub async fn load() -> Result<SdkConfig> {
    jammy_s3::single_attempt(TIMEOUT).await
}

pub struct Dynamo {
    client: aws_sdk_dynamodb::Client,
    table: String,
    key: (String, AttributeValue),
}

fn text(value: &str) -> AttributeValue {
    AttributeValue::S(value.to_owned())
}

fn number(value: i64) -> AttributeValue {
    AttributeValue::N(value.to_string())
}

fn integer(item: &HashMap<String, AttributeValue>, name: &str) -> i64 {
    let value = item.get(name).and_then(|value| value.as_n().ok());
    value.and_then(|text| text.parse().ok()).unwrap_or_default()
}

impl Dynamo {
    pub fn new(sdk: &SdkConfig, endpoint: &str, table: &str, key: (&str, &str)) -> Self {
        let mut config = aws_sdk_dynamodb::config::Builder::from(sdk);
        if !endpoint.is_empty() {
            config = config.endpoint_url(endpoint);
        }
        Self {
            client: aws_sdk_dynamodb::Client::from_conf(config.build()),
            table: table.to_owned(),
            key: (key.0.to_owned(), text(key.1)),
        }
    }
}

#[async_trait]
impl Table for Dynamo {
    async fn read(&self) -> Result<Option<Item>> {
        let (name, value) = self.key.clone();
        let output = self
            .client
            .get_item()
            .table_name(&self.table)
            .key(name, value)
            .consistent_read(true)
            .send()
            .await?;
        let item = output.item.filter(|item| !item.is_empty());
        Ok(item.map(|item| Item {
            holder: item
                .get("holder")
                .and_then(|holder| holder.as_s().ok())
                .cloned(),
            epoch: integer(&item, "epoch"),
            expires_at: integer(&item, "expires_at"),
        }))
    }

    async fn create(&self, holder: &str, expires_at: i64) -> Result<Option<i64>> {
        let (name, value) = self.key.clone();
        let result = self
            .client
            .update_item()
            .table_name(&self.table)
            .key(&name, value)
            .update_expression("SET holder = :holder, expires_at = :expires ADD epoch :one")
            .condition_expression("attribute_not_exists(#key)")
            .expression_attribute_names("#key", name)
            .expression_attribute_values(":holder", text(holder))
            .expression_attribute_values(":expires", number(expires_at))
            .expression_attribute_values(":one", number(1))
            .return_values(ReturnValue::UpdatedNew)
            .send()
            .await;
        match result {
            Ok(output) => {
                let attributes = output.attributes.unwrap_or_default();
                Ok(Some(integer(&attributes, "epoch")))
            }
            Err(error)
                if error
                    .as_service_error()
                    .is_some_and(|error| error.is_conditional_check_failed_exception()) =>
            {
                Ok(None)
            }
            Err(error) => Err(error.into()),
        }
    }

    async fn renew(&self, holder: &str, epoch: i64, expires_at: i64) -> Result<bool> {
        let (name, value) = self.key.clone();
        let result = self
            .client
            .update_item()
            .table_name(&self.table)
            .key(name, value)
            .update_expression("SET expires_at = :expires")
            .condition_expression("holder = :holder AND epoch = :epoch")
            .expression_attribute_values(":holder", text(holder))
            .expression_attribute_values(":epoch", number(epoch))
            .expression_attribute_values(":expires", number(expires_at))
            .send()
            .await;
        match result {
            Ok(_) => Ok(true),
            Err(error)
                if error
                    .as_service_error()
                    .is_some_and(|error| error.is_conditional_check_failed_exception()) =>
            {
                Ok(false)
            }
            Err(error) => Err(error.into()),
        }
    }
}

pub struct Sqs {
    client: aws_sdk_sqs::Client,
    receiver: aws_sdk_sqs::Client,
    url: String,
}

impl Sqs {
    pub fn new(sdk: &SdkConfig, endpoint: &str, url: &str) -> Self {
        let mut config = aws_sdk_sqs::config::Builder::from(sdk);
        if !endpoint.is_empty() {
            config = config.endpoint_url(endpoint);
        }
        let receiver = config.clone().timeout_config(bounded(RECEIVE_TIMEOUT));
        Self {
            client: aws_sdk_sqs::Client::from_conf(config.build()),
            receiver: aws_sdk_sqs::Client::from_conf(receiver.build()),
            url: url.to_owned(),
        }
    }
}

#[async_trait]
impl Queue for Sqs {
    async fn receive(&self, attributes: &[&str]) -> Result<Vec<Message>> {
        let names = attributes.iter().map(|name| (*name).to_owned()).collect();
        let output = self
            .receiver
            .receive_message()
            .queue_url(&self.url)
            .max_number_of_messages(BATCH)
            .wait_time_seconds(WAIT_SECONDS)
            .set_message_attribute_names(Some(names))
            .send()
            .await?;
        let messages = output.messages.unwrap_or_default().into_iter();
        Ok(messages
            .map(|message| Message {
                id: message.message_id.unwrap_or_default(),
                receipt: message.receipt_handle.unwrap_or_default(),
                body: message.body.unwrap_or_default(),
                attributes: message
                    .message_attributes
                    .unwrap_or_default()
                    .into_iter()
                    .filter_map(|(name, value)| Some((name, value.string_value?)))
                    .collect(),
            })
            .collect())
    }

    async fn delete(&self, receipt: &str) -> Result<()> {
        let request = self.client.delete_message().queue_url(&self.url);
        request.receipt_handle(receipt).send().await?;
        Ok(())
    }

    async fn release(&self, receipts: &[&str]) -> Result<()> {
        let entry = |(index, receipt): (usize, &&str)| {
            ChangeMessageVisibilityBatchRequestEntry::builder()
                .id(index.to_string())
                .receipt_handle(*receipt)
                .visibility_timeout(0)
                .build()
        };
        let entries: Result<Vec<_>, _> = receipts.iter().enumerate().map(entry).collect();
        self.client
            .change_message_visibility_batch()
            .queue_url(&self.url)
            .set_entries(Some(entries?))
            .send()
            .await?;
        Ok(())
    }

    async fn check(&self) -> Result<()> {
        self.client
            .get_queue_attributes()
            .queue_url(&self.url)
            .attribute_names(QueueAttributeName::QueueArn)
            .send()
            .await?;
        Ok(())
    }
}
