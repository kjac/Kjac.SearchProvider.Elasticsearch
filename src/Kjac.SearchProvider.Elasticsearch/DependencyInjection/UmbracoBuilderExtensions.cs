using Kjac.SearchProvider.Elasticsearch.Extensions;
using Microsoft.Extensions.DependencyInjection;
using Umbraco.Cms.Core.DependencyInjection;
using Umbraco.Cms.Core.Models;
using Umbraco.Cms.Core.Notifications;
using Kjac.SearchProvider.Elasticsearch.NotificationHandlers;
using Umbraco.Cms.Core.Search.Configuration;
using Umbraco.Cms.Core.Search.Indexing;
using CoreConstants = Umbraco.Cms.Core.Constants;

namespace Kjac.SearchProvider.Elasticsearch.DependencyInjection;

public static class UmbracoBuilderExtensions
{
    public static IUmbracoBuilder AddElasticsearchSearchProvider(this IUmbracoBuilder builder)
    {
        builder.Services.AddElasticsearch(builder.Config);

        builder.Services.Configure<IndexOptions>(
            options =>
            {
                // register Elasticsearch indexes for draft and published content
                options.RegisterElasticsearchContentIndex<IDraftContentChangeStrategy>(
                    CoreConstants.Search.IndexAliases.DraftContent,
                    UmbracoObjectTypes.Document
                );
                options.RegisterElasticsearchContentIndex<IPublishedContentChangeStrategy>(
                    CoreConstants.Search.IndexAliases.PublishedContent,
                    UmbracoObjectTypes.Document
                );

                // register Elasticsearch index for media
                options.RegisterElasticsearchContentIndex<IDraftContentChangeStrategy>(
                    CoreConstants.Search.IndexAliases.DraftMedia,
                    UmbracoObjectTypes.Media
                );

                // register Elasticsearch index for members
                options.RegisterElasticsearchContentIndex<IDraftContentChangeStrategy>(
                    CoreConstants.Search.IndexAliases.DraftMembers,
                    UmbracoObjectTypes.Member
                );
            }
        );

        // ensure all indexes exist before Umbraco has finished start-up
        builder.AddNotificationAsyncHandler<UmbracoApplicationStartingNotification, EnsureIndexesNotificationHandler>();

        return builder;
    }
}
