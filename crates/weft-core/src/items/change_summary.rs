//! Read-only change summary pages share the concurrent item-reads lane and Connect service.
use super::*;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ItemChangeSummaryPageRequest {
    pub space: ItemSpaceKey,
    pub from: ItemReadVersion,
    pub expected: ItemReadVersion,
    pub through_change_head: Option<u64>,
    pub include_multi: bool,
    pub skip_property_only_commits: bool,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ItemChangeSummaryPageResponse {
    pub available: bool,
    pub through: Option<ItemReadVersion>,
    pub summary: Option<ItemChangeSummary>,
}

impl ItemChangeSummaryPageRequest {
    pub(crate) fn validate(&self) -> Result<u64, ConnectError> {
        if self.from.epoch.is_empty()
            || self.expected.epoch.is_empty()
            || self.from.validate().is_err()
            || self.expected.validate().is_err()
        {
            return Err(error(ItemError::InvalidVersion));
        }
        let end = self
            .through_change_head
            .unwrap_or(self.expected.change_head);
        if end > self.expected.change_head {
            return Err(error(ItemError::InvalidPage));
        }
        Ok(end)
    }
}

impl ItemAccess {
    pub(crate) async fn item_change_summary_page(
        &self,
        request: ItemChangeSummaryPageRequest,
    ) -> Result<ItemChangeSummaryPageResponse, ConnectError> {
        let end = request.validate()?;
        self.run_item_read(move |reads| {
            Box::pin(async move {
                let skip = request.skip_property_only_commits;
                let page = if request.include_multi {
                    reads
                        .item_change_summary_window_through_filtered(
                            &request.space,
                            &request.from,
                            &request.expected,
                            end,
                            |_| !skip,
                        )
                        .await
                } else {
                    reads
                        .item_change_summary_page_through_filtered(
                            &request.space,
                            &request.from,
                            &request.expected,
                            end,
                            |_| !skip,
                        )
                        .await
                }
                .map_err(error)?;
                Ok(match page {
                    Some(page) => ItemChangeSummaryPageResponse {
                        available: true,
                        through: Some(page.through),
                        summary: Some(*page.summary),
                    },
                    None => ItemChangeSummaryPageResponse {
                        available: false,
                        through: None,
                        summary: None,
                    },
                })
            })
        })
        .await
    }
}
