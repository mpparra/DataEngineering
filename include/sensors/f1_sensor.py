from adlfs import AzureBlobFileSystem


def make_adls_client(storage_account_name: str, storage_account_key: str):
    """
    Cliente ADLS Gen2 usando Shared Key.
    """
    return AzureBlobFileSystem(
        account_name=storage_account_name,
        account_key=storage_account_key,
    )


def bronze_all_datasets_exist(abfs_client, file_date: str, datasets: list):
    """
    Verifica si existen TODAS las carpetas:
        bronze/raw/<dataset>/<file_date>
    """
    base_path = "bronze/raw"

    for ds in datasets:
        path = f"{base_path}/{ds}/{file_date}"

        try:
            exists = abfs_client.exists(path)
        except Exception as e:
            print(f"[Sensor Error] Cannot check path {path}: {e}")
            return False

        if not exists:
            print(f"[Sensor] Missing dataset path: {path}")
            return False

    print(f"[Sensor] All raw datasets exist for {file_date}")
    return True

