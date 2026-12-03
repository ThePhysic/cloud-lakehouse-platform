# Power BI business reports

Generate a native Power BI project for one immutable local publication. The project includes a semantic model, two report pages, eight native visuals, location relationships, and explicit DAX measures. The import queries pin the release directory so one refresh reads a consistent set of governed CSV files.

The checked-in [Enterprise project](Enterprise/Enterprise.pbip) has a placeholder `ReleaseFolder` parameter. The generator fills this parameter for the selected publication and verifies the input file checksums. In Desktop the parameter can also be edited through **Transform data → Edit parameters**.

```sh
python -m dashboards.powerbi --release .p7/warehouse/releases/RELEASE_ID --output dashboards/local
```

Open `dashboards/local/Enterprise.pbip` in Power BI Desktop and select **Refresh**. The **Logistics and finance** page displays shipment performance, receivables aging, and customer balances. The **Membership and locations** page displays growth, recurring revenue, churn, retention, and utilization. Each page shows the report's source cutoff, published timestamp and quality result. Use the monthly rows or chart points to inspect a period. Retention and churn divide the summed counts in the current filter context. Active member counts and MRR use the last reporting date visible in that context.

## Verified Desktop refresh

Microsoft Power BI Desktop 2.160.1151.0 for Windows opened the generated PBIP and refreshed the release with 100 synthetic shipments at the March 31, 2025 cutoff. The finance page showed 91 completed shipments, 49.5% on time (45/91) and $29,472.85 outstanding. The membership page showed March MRR of $12,965, churn of 15.0%, and retention of 85.0%. The publication table showed the March 31 cutoff and passing quality gate. Both screenshots came from the running Desktop application. [Finance page](../reports/warehouse-powerbi-finance.png) · [Membership page](../reports/warehouse-powerbi-memberships.png)

The combined project is intended for a finance-authorized analyst using synthetic data. Export a scope-appropriate model before distributing sensitive financial information to other roles. To switch releases, regenerate the project into another directory and refresh. Power BI Service hosting and scheduled refresh require separate workspace and gateway configuration.

The project builder follows the native report and semantic model definitions documented by Microsoft. [Power BI report format](https://learn.microsoft.com/en-us/power-bi/developer/projects/projects-report) · [Power BI semantic model format](https://learn.microsoft.com/en-us/power-bi/developer/projects/projects-dataset)
