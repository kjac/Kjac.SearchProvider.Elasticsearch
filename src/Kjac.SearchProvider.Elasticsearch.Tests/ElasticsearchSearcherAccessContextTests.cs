using Kjac.SearchProvider.Elasticsearch.Services;
using Umbraco.Cms.Core.Models;
using Umbraco.Cms.Core.Search.Indexing;
using Umbraco.Cms.Core.Search.Querying;

namespace Kjac.SearchProvider.Elasticsearch.Tests;

public class ElasticsearchSearcherAccessContextTests : ElasticsearchTestBase
{
    private const string IndexAlias = "testindex";

    private readonly Dictionary<int, Guid> _documentIds = [];
    private readonly Guid _principalId = Guid.NewGuid();
    private readonly Guid _groupId = Guid.NewGuid();

    protected override async Task PerformOneTimeSetUpAsync()
    {
        await EnsureIndex();
        IElasticsearchIndexer indexer = GetRequiredService<IElasticsearchIndexer>();

        for (var i = 1; i <= 100; i++)
        {
            var id = Guid.NewGuid();
            _documentIds[i] = id;

            await indexer.AddOrUpdateAsync(
                IndexAlias,
                id,
                UmbracoObjectTypes.Document,
                [new Variation(Culture: null, Segment: null)],
                [
                    new IndexField(
                        "theField",
                        new IndexValue { Texts = ["search"] },
                        Culture: null,
                        Segment: null
                    )
                ],
                i % 2 == 0
                    ? null
                    : i > 50
                        ? new ContentProtection([_groupId])
                        : new ContentProtection([_principalId]),
                TestContext.CurrentContext.CancellationToken
            );
        }

        await WaitForIndexingOperationsToCompleteAsync();
    }

    protected override async Task PerformOneTimeTearDownAsync()
        => await DeleteIndex(IndexAlias);

    [Test]
    public async Task CanSearchAsAnonymous()
    {
        SearchResult result = await SearchAsync(null);
        Assert.Multiple(() =>
        {
            Assert.That(result.Total, Is.EqualTo(50));
            Assert.That(
                _documentIds.Where(d => d.Key % 2 == 0).Select(d => d.Value),
                Is.EquivalentTo(result.Documents.Select(d => d.Id)));
        });
    }

    [Test]
    public async Task CanSearchAsSpecificPrincipal()
    {
        SearchResult result = await SearchAsync(new AccessContext(_principalId, null));
        Assert.Multiple(() =>
        {
            Assert.That(result.Total, Is.EqualTo(75));
            Assert.That(
                _documentIds.Where(d => d.Key <= 50 || d.Key % 2 == 0).Select(d => d.Value),
                Is.EquivalentTo(result.Documents.Select(d => d.Id)));
        });
    }

    [Test]
    public async Task CanSearchAsGroup()
    {
        SearchResult result = await SearchAsync(new AccessContext(Guid.NewGuid(), [_groupId]));
        Assert.Multiple(() =>
        {
            Assert.That(result.Total, Is.EqualTo(75));
            Assert.That(
                _documentIds.Where(d => d.Key > 50 || d.Key % 2 == 0).Select(d => d.Value),
                Is.EquivalentTo(result.Documents.Select(d => d.Id)));
        });
    }

    [Test]
    public async Task CanBypassProtection()
    {
        SearchResult result = await SearchAsync(AccessContext.BypassProtection());
        Assert.Multiple(() =>
        {
            Assert.That(result.Total, Is.EqualTo(100));
            Assert.That(_documentIds.Values, Is.EquivalentTo(result.Documents.Select(d => d.Id)));
        });
    }

    private async Task<SearchResult> SearchAsync(AccessContext? accessContext)
    {
        IElasticsearchSearcher searcher = GetRequiredService<IElasticsearchSearcher>();
        SearchResult result = await searcher.SearchAsync(IndexAlias, query: "search", accessContext: accessContext, take: 100);

        Assert.That(result, Is.Not.Null);
        return result;
    }

    private async Task EnsureIndex()
    {
        await DeleteIndex(IndexAlias);

        await GetRequiredService<IElasticsearchIndexManager>().EnsureAsync(IndexAlias, TestContext.CurrentContext.CancellationToken);
    }
}
