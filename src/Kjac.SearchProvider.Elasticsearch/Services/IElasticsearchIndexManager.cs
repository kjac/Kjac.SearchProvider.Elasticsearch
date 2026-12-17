namespace Kjac.SearchProvider.Elasticsearch.Services;

public interface IElasticsearchIndexManager
{
    Task EnsureAsync(string indexAlias, CancellationToken cancellationToken);

    Task ResetAsync(string indexAlias, CancellationToken cancellationToken);
}
