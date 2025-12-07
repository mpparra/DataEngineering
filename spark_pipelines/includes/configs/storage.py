def configure_storage(spark, dbutils):
    """
    Configura Spark para acceder a ADLS usando secrets de Azure Key Vault.
    Devuelve el nombre de la storage account.
    """
    storage_account_name = dbutils.secrets.get(
        scope='formula1-scope',
        key='storage-account-name')

    storage_account_key = dbutils.secrets.get(
        scope='formula1-scope',
        key='storage-account-key')

    spark.conf.set(
        f"fs.azure.account.key.{storage_account_name}.dfs.core.windows.net",
        storage_account_key)

    return storage_account_name



