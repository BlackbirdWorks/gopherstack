resource "aws_vpc" "example" {
  cidr_block = "{{.VPCCidr}}"
}

resource "aws_security_group" "a" {
  name   = "{{.Prefix}}-a"
  vpc_id = aws_vpc.example.id
}

resource "aws_security_group" "b" {
  name   = "{{.Prefix}}-b"
  vpc_id = aws_vpc.example.id
}

resource "aws_vpc_security_group_ingress_rule" "cidr" {
  security_group_id = aws_security_group.a.id
  cidr_ipv4         = "10.0.0.0/8"
  from_port         = 80
  to_port           = 80
  ip_protocol       = "tcp"

  tags = {
    Name = "{{.Prefix}}-cidr"
    Tier = "{{.Tier}}"
  }
}

resource "aws_vpc_security_group_ingress_rule" "group" {
  security_group_id            = aws_security_group.a.id
  referenced_security_group_id = aws_security_group.b.id
  from_port                    = 443
  to_port                      = 443
  ip_protocol                  = "tcp"
}

resource "aws_vpc_security_group_ingress_rule" "ipv6" {
  security_group_id = aws_security_group.a.id
  cidr_ipv6         = "2001:db8::/32"
  from_port         = 22
  to_port           = 22
  ip_protocol       = "tcp"
}

resource "aws_vpc_security_group_egress_rule" "all" {
  security_group_id = aws_security_group.a.id
  cidr_ipv4         = "0.0.0.0/0"
  ip_protocol       = "-1"
}

resource "aws_key_pair" "example" {
  key_name   = "{{.Prefix}}-key"
  public_key = "ssh-ed25519 AAAAC3NzaC1lZDI1NTE5AAAAIOMqqnkVzrm0SdG6UOoqKLsabgH5C9okWi0dh2l9GKJl test"

  tags = {
    Tier = "{{.Tier}}"
  }
}
