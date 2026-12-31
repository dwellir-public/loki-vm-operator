# Releasing to charmhub

Login to the user: dwellir-snapcrafters

```bash
charmcraft login 
```

```bash
charmcraft pack 
charmcraft upload loki-vm_ubuntu@24.04-amd64.charm
charmcraft upload loki-vm_ubuntu@26.04-amd64.charm
charmcraft release loki-vm -r <release-number> -c edge  # once per uploaded revision
```
