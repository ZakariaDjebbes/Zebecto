using System;
using Microsoft.EntityFrameworkCore.Migrations;

#nullable disable

namespace Zebecto.LogIngestion.Infrastructure.Persistence.Migrations
{
    /// <inheritdoc />
    public partial class InitialCreate : Migration
    {
        /// <inheritdoc />
        protected override void Up(MigrationBuilder migrationBuilder)
        {
            migrationBuilder.CreateTable(
                name: "LogEvents",
                columns: table => new
                {
                    Id = table.Column<long>(type: "bigint", nullable: false)
                        .Annotation("SqlServer:Identity", "1, 1"),
                    EventType = table.Column<string>(type: "nvarchar(256)", maxLength: 256, nullable: false),
                    Content = table.Column<string>(type: "nvarchar(max)", nullable: false),
                    Metadata = table.Column<string>(type: "nvarchar(max)", nullable: true),
                    OccurredAt = table.Column<DateTimeOffset>(type: "datetimeoffset", nullable: false),
                    IngestedAt = table.Column<DateTimeOffset>(type: "datetimeoffset", nullable: false),
                    SourceTopic = table.Column<string>(type: "nvarchar(255)", maxLength: 255, nullable: false),
                    SourcePartition = table.Column<int>(type: "int", nullable: false),
                    SourceOffset = table.Column<long>(type: "bigint", nullable: false)
                },
                constraints: table =>
                {
                    table.PrimaryKey("PK_LogEvents", x => x.Id);
                    table.CheckConstraint("CK_LogEvents_Metadata_IsJson", "ISJSON([Metadata]) = 1");
                });

            migrationBuilder.CreateIndex(
                name: "IX_LogEvents_EventType_OccurredAt",
                table: "LogEvents",
                columns: new[] { "EventType", "OccurredAt" });

            migrationBuilder.CreateIndex(
                name: "UX_LogEvents_Source",
                table: "LogEvents",
                columns: new[] { "SourceTopic", "SourcePartition", "SourceOffset" },
                unique: true);
        }

        /// <inheritdoc />
        protected override void Down(MigrationBuilder migrationBuilder)
        {
            migrationBuilder.DropTable(
                name: "LogEvents");
        }
    }
}
