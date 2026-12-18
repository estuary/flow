Workbooks copied unmodified from the `tests/` directory of
[calamine](https://github.com/tafia/calamine) at commit
`7d24f611f8efdb7bfcd2f976810033f82c6acedd`, under the MIT license in
`LICENSE-MIT.md`. They cover formats that `../generate.py` can't write:

- `date.xls` and `date.xlsb`: dates and a duration, without a header row.
- `cfb_difat_oom.xls`: a crafted file from RUSTSEC-2026-0436, which must fail
  to parse without exhausting memory.
